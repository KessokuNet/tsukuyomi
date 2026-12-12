//! The ACP side: the methods a client calls, and the updates it is sent.
//!
//! # The methods
//!
//! | method | what it does here |
//! |---|---|
//! | `initialize` | advertises `loadSession`, and the protocol version it was asked with |
//! | `session/new` | derives the session from the working directory, makes sure it exists, and answers its id |
//! | `session/load` | the same session, its stored conversation replayed as `user_message_chunk` / `agent_message_chunk` |
//! | `session/prompt` | sends the text to the bot, then follows the turn until it ends |
//! | `session/cancel` | stops following; the web channel has no way to stop a turn already running in a place |
//! | `session/update` (out) | `agent_message_chunk`, `agent_thought_chunk`, `tool_call`, `tool_call_update` |
//!
//! Not implemented, on purpose: `authenticate` (no auth methods are advertised, because
//! the token is in this process's configuration and never travels through the client),
//! `session/set_mode` (there are no modes), and the MCP-server fields of `session/new`
//! (the bot's tools are its own, and handing this bridge MCP servers would be a second
//! toolset the bot never sees). `terminal/*` and `fs/*` are not used either: this bridge
//! runs no tools. See `tools` for where a local tool path comes from instead.
//!
//! # One prompt at a time, per session
//!
//! A bot place runs one turn at a time. A prompt that arrives while a turn is running is
//! refused with an error rather than queued here, because the queue that matters is the place's:
//! a client that wants to add to a running turn has `session/cancel` and then a new prompt,
//! which is the same thing the bot's own surfaces do.
//!
//! # Cancelling
//!
//! `session/cancel` stops this bridge from following the turn and answers `cancelled`, as
//! ACP requires. It cannot stop the bot's turn: the web channel has no cancel for a place.
//! The turn finishes, its message still lands in the place, and the next prompt finds it in
//! the history. That is a limitation of today's web-channel API, not of the mapping, and it goes
//! away with the real session API the interface in `sessions` is shaped for.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::v1::schema as acp;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::{Agent, Client, ConnectTo, Error as AcpError};
use serde_json::Value;

use crate::sessions::{
    session_for, Message, Session, SessionEvent, Sessions, Subscription, TurnKind,
};

/// The most of a tool's output that goes into a `tool_call_update`. The web channel already cuts a
/// result at 8 000 characters; this is the second cut, for the client's layout.
pub const RESULT_LIMIT: usize = 8_000;

/// How many times a stream that broke is reopened before the turn is given up on.
pub const RECONNECTS: usize = 5;

/// What the server was told at startup.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// The room name prefix (`--prefix`).
    pub prefix: String,
    /// A room pinned by `--room`, instead of one derived from the working directory.
    pub room: Option<String>,
    /// How long a prompt may wait for its turn before the bridge stops waiting.
    pub turn_timeout: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            prefix: crate::sessions::DEFAULT_PREFIX.to_string(),
            room: None,
            turn_timeout: Duration::from_secs(30 * 60),
        }
    }
}

/// The ACP agent: the methods above, over one [`Sessions`].
pub struct Server {
    sessions: Arc<dyn Sessions>,
    config: ServerConfig,
    live: Mutex<HashMap<String, Arc<Live>>>,
}

/// One session this connection has in play.
struct Live {
    session: Session,
    /// The current turn's cancel flag; a new one starts with every prompt.
    cancel: Mutex<Arc<Cancel>>,
    /// Held for as long as a prompt is being followed.
    busy: tokio::sync::Mutex<()>,
}

impl Live {
    fn new(session: Session) -> Self {
        Self {
            session,
            cancel: Mutex::new(Arc::new(Cancel::default())),
            busy: tokio::sync::Mutex::new(()),
        }
    }

    /// Start a new turn: a fresh cancel flag, and the flag from before is dropped so a
    /// cancel that arrived for the previous turn cannot cancel this one.
    fn begin(&self) -> Arc<Cancel> {
        let cancel = Arc::new(Cancel::default());
        *self.cancel.lock().expect("the cancel flag is not poisoned") = cancel.clone();
        cancel
    }

    fn cancel(&self) -> Arc<Cancel> {
        self.cancel
            .lock()
            .expect("the cancel flag is not poisoned")
            .clone()
    }
}

/// A turn's cancellation, as a flag a notifier wakes.
#[derive(Default)]
struct Cancel {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancel {
    fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        self.notify.notified().await;
    }
}

impl Server {
    /// A server over `sessions`.
    pub fn new(sessions: Arc<dyn Sessions>, config: ServerConfig) -> Self {
        Self {
            sessions,
            config,
            live: Mutex::new(HashMap::new()),
        }
    }

    /// Run the connection on `transport` until it closes.
    ///
    /// `transport` is `Stdio` for the binary and `Channel::duplex()`'s far end in a test;
    /// nothing in the handlers knows which.
    pub async fn serve<C>(self, transport: C) -> Result<(), AcpError>
    where
        C: ConnectTo<Agent> + 'static,
    {
        let server = Arc::new(self);
        Agent
            .v1()
            .name("tsukuyomi-acp")
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::InitializeRequest, responder, _cx| {
                        responder.respond(server.initialize(request))
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::NewSessionRequest, responder, _cx| {
                        server.new_session(request, responder).await
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::LoadSessionRequest, responder, cx| {
                        server.load_session(request, responder, &cx).await
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::PromptRequest, responder, cx| {
                        server.prompt(request, responder, cx)
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_notification(
                {
                    let server = server.clone();
                    async move |notification: acp::CancelNotification, _cx| {
                        server.cancel(&notification);
                        Ok(())
                    }
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_to(transport)
            .await
    }

    /// What this bridge can do, in the client's vocabulary.
    fn initialize(&self, request: acp::InitializeRequest) -> acp::InitializeResponse {
        acp::InitializeResponse::new(request.protocol_version)
            .agent_capabilities(acp::AgentCapabilities::new().load_session(true))
            .agent_info(
                acp::Implementation::new("tsukuyomi-acp", env!("CARGO_PKG_VERSION"))
                    .title("tsukuyomi, through pots"),
            )
    }

    /// The session a working directory is, made on the bot side if it is not there.
    async fn attach(&self, session: Session) -> Result<(), AcpError> {
        self.sessions
            .attach(&session)
            .await
            .map_err(internal)?;
        self.live
            .lock()
            .expect("the session map is not poisoned")
            .insert(session.id().to_string(), Arc::new(Live::new(session)));
        Ok(())
    }

    /// The session `request.cwd` names, under the configured prefix (or the pinned room).
    fn session_for(&self, cwd: &std::path::Path) -> Result<Session, AcpError> {
        match &self.config.room {
            Some(room) => Session::new(room).map_err(|error| invalid(error.to_string())),
            None => session_for(&self.config.prefix, cwd).map_err(|error| invalid(error.to_string())),
        }
    }

    async fn new_session(
        &self,
        request: acp::NewSessionRequest,
        responder: agent_client_protocol::v1::Responder<acp::NewSessionResponse>,
    ) -> Result<(), AcpError> {
        let session = self.session_for(&request.cwd)?;
        let id = session.id().to_string();
        self.attach(session).await?;
        responder.respond(acp::NewSessionResponse::new(acp::SessionId::new(id)))
    }

    /// The session an id names, with its conversation replayed.
    ///
    /// The replay is what `session/load` is for: a client that stored the id opens the
    /// same conversation after a restart and shows what was said. An id this bridge did not
    /// hand out (a client that made one up) falls back to the directory's session, which
    /// is the only thing the request says that can be honoured.
    async fn load_session(
        &self,
        request: acp::LoadSessionRequest,
        responder: agent_client_protocol::v1::Responder<acp::LoadSessionResponse>,
        cx: &ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let wanted = request.session_id.0.to_string();
        let session = match Session::from_id(&wanted) {
            Ok(session) => session,
            Err(_) => self.session_for(&request.cwd)?,
        };
        let id = acp::SessionId::new(session.id().to_string());
        let history = self
            .sessions
            .history(&session, 200)
            .await
            .map_err(internal)?;
        self.attach(session).await?;
        for message in history {
            cx.send_notification(acp::SessionNotification::new(
                id.clone(),
                message_update(&message),
            ))?;
        }
        responder.respond(acp::LoadSessionResponse::new())
    }

    /// Follow a prompt's turn, and answer when it ends.
    ///
    /// The work is spawned rather than done in the handler: a handler that awaited the turn
    /// would hold the connection's dispatch loop, and the client's own messages would wait
    /// behind a turn that takes minutes.
    fn prompt(
        &self,
        request: acp::PromptRequest,
        responder: agent_client_protocol::v1::Responder<acp::PromptResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), AcpError> {
        let id = request.session_id.0.to_string();
        let live = self
            .live
            .lock()
            .expect("the session map is not poisoned")
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid(format!("no session `{id}`: call session/new first")))?;
        let sessions = self.sessions.clone();
        let timeout = self.config.turn_timeout;
        let session = request.session_id.clone();
        let text = prompt_text(&request.prompt);
        if text.trim().is_empty() {
            return Err(invalid("the prompt is empty: send a text block"));
        }
        let sender = cx.clone();
        cx.spawn(async move {
            let answer = follow(&sessions, &session, &live, text, timeout, &sender).await;
            responder.respond_with_result(answer)
        })?;
        Ok(())
    }

    /// Stop following the turn in `notification.session_id`.
    fn cancel(&self, notification: &acp::CancelNotification) {
        let id = notification.session_id.0.to_string();
        let live = self
            .live
            .lock()
            .expect("the session map is not poisoned")
            .get(&id)
            .cloned();
        if let Some(live) = live {
            live.cancel().cancel();
        }
    }
}

/// The text of a prompt: its text blocks, its links, and a note for anything else.
fn prompt_text(blocks: &[acp::ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            acp::ContentBlock::Text(text) => Some(text.text.clone()),
            acp::ContentBlock::ResourceLink(link) => Some(link.uri.clone()),
            acp::ContentBlock::Resource(resource) => Some(format!("{:?}", resource.resource)),
            acp::ContentBlock::Image(_) | acp::ContentBlock::Audio(_) => {
                Some("[an attachment the bridge cannot forward]".to_string())
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// A stored message as the update a client shows it with.
fn message_update(message: &Message) -> acp::SessionUpdate {
    let chunk =
        acp::ContentChunk::new(acp::ContentBlock::Text(acp::TextContent::new(message.text.clone())));
    if message.from_me {
        acp::SessionUpdate::AgentMessageChunk(chunk)
    } else {
        acp::SessionUpdate::UserMessageChunk(chunk)
    }
}

/// Send a prompt to the bot and stream what the turn does until it ends.
async fn follow(
    sessions: &Arc<dyn Sessions>,
    id: &acp::SessionId,
    live: &Arc<Live>,
    text: String,
    timeout: Duration,
    cx: &ConnectionTo<Client>,
) -> Result<acp::PromptResponse, AcpError> {
    // A turn already running in the place refuses this one: the place runs one at a time, and
    // queueing in the bridge would hide that from the person waiting for an answer.
    let _busy = live
        .busy
        .try_lock()
        .map_err(|_| invalid("a turn is already running in this session; cancel it first"))?;
    let cancel = live.begin();

    // Subscribe before sending: a stream opened after the turn starts would miss the
    // frames that arrived in between, and the channel's replay only covers the turn that
    // is running, not the ones that finished a moment ago.
    let events = sessions
        .subscribe(&live.session, None)
        .await
        .map_err(internal)?;
    let mut watcher = Watcher::new(sessions.clone(), live.session.clone(), events);
    let sent = sessions
        .send(&live.session, &text)
        .await
        .map_err(internal)?;

    let mut follower = Follower::new(id.clone(), sent.working);
    let deadline = tokio::time::Instant::now() + timeout;
    let cancelled = cancel.cancelled();
    tokio::pin!(cancelled);
    if cancel.is_cancelled() {
        return Ok(acp::PromptResponse::new(acp::StopReason::Cancelled));
    }
    loop {
        let event = tokio::select! {
            _ = &mut cancelled => {
                return Ok(acp::PromptResponse::new(acp::StopReason::Cancelled));
            }
            event = watcher.next() => event.map_err(internal)?,
            _ = tokio::time::sleep_until(deadline) => {
                cx.send_notification(acp::SessionNotification::new(
                    id.clone(),
                    acp::SessionUpdate::AgentMessageChunk(acp::ContentChunk::new(
                        acp::ContentBlock::Text(acp::TextContent::new(format!(
                            "The bridge stopped waiting after {} minutes. The turn is still running in {}; its message will land there.",
                            timeout.as_secs() / 60,
                            live.session.place(),
                        ))),
                    )),
                ))?;
                return Ok(acp::PromptResponse::new(acp::StopReason::EndTurn));
            }
        };
        let Some(event) = event else {
            return Err(internal(format!(
                "pots closed the stream of {} before the turn ended",
                live.session.place()
            )));
        };
        match follower.feed(event) {
            Step::Continue(updates) => {
                for update in updates {
                    cx.send_notification(acp::SessionNotification::new(id.clone(), update))?;
                }
            }
            Step::Done => return Ok(acp::PromptResponse::new(acp::StopReason::EndTurn)),
            Step::Aborted => return Ok(acp::PromptResponse::new(acp::StopReason::Refusal)),
        }
    }
}

/// A session's stream, reopened when it breaks.
struct Watcher {
    sessions: Arc<dyn Sessions>,
    session: Session,
    events: Box<dyn Subscription>,
    reconnects: usize,
}

impl Watcher {
    fn new(sessions: Arc<dyn Sessions>, session: Session, events: Box<dyn Subscription>) -> Self {
        Self {
            sessions,
            session,
            events,
            reconnects: 0,
        }
    }

    /// The next event, reopening the stream from the last frame number when it broke.
    async fn next(&mut self) -> stable_eyre::Result<Option<SessionEvent>> {
        loop {
            match self.events.next().await {
                Ok(Some(event)) => {
                    self.reconnects = 0;
                    return Ok(Some(event));
                }
                Ok(None) => {
                    if self.reconnects >= RECONNECTS {
                        return Ok(None);
                    }
                    self.reconnect().await?;
                }
                Err(error) => {
                    if self.reconnects >= RECONNECTS {
                        return Err(error);
                    }
                    self.reconnect().await?;
                }
            }
        }
    }

    async fn reconnect(&mut self) -> stable_eyre::Result<()> {
        self.reconnects += 1;
        tokio::time::sleep(Duration::from_millis(200 * self.reconnects as u64)).await;
        let after = self.events.last_id();
        self.events = self.sessions.subscribe(&self.session, after).await?;
        Ok(())
    }
}

/// What one event did to the client.
enum Step {
    /// Send these updates (possibly none).
    Continue(Vec<acp::SessionUpdate>),
    /// The turn ended.
    Done,
    /// The turn ended before its end.
    Aborted,
}

/// A tool call this bridge has shown the client but not yet seen the end of.
struct OpenCall {
    name: String,
    id: String,
}

/// One turn's frames, as the updates a client understands.
struct Follower {
    session: acp::SessionId,
    /// Whether a turn other than this prompt's is running: its lines are not this prompt's
    /// to show, and it is skipped until it ends.
    skipping: bool,
    /// The answer text already streamed, so the message that repeats it is not sent twice.
    streamed: String,
    calls: Vec<OpenCall>,
    counter: AtomicUsize,
}

impl Follower {
    fn new(session: acp::SessionId, skipping: bool) -> Self {
        Self {
            session,
            skipping,
            streamed: String::new(),
            calls: Vec::new(),
            counter: AtomicUsize::new(0),
        }
    }

    fn feed(&mut self, event: SessionEvent) -> Step {
        match event {
            SessionEvent::Ready { working, .. } => {
                // The stream's own idea of what is running is fresher than the post's.
                if !working {
                    self.skipping = false;
                }
                Step::Continue(Vec::new())
            }
            SessionEvent::Turn { kind, data } => self.turn(kind, data),
            SessionEvent::Message(message) => {
                if self.skipping || !message.from_me {
                    return Step::Continue(Vec::new());
                }
                if covers(&self.streamed, &message.text) {
                    // The model's own text already went out as it streamed; the message is
                    // the same words, and showing both would show them twice.
                    return Step::Continue(Vec::new());
                }
                Step::Continue(vec![chunk_update(message.text)])
            }
            // A wake is the gateway deciding to work here, and an answer to a form is not
            // this prompt's. Neither is shown.
            SessionEvent::Wake { .. } | SessionEvent::Other { .. } => {
                Step::Continue(Vec::new())
            }
        }
    }

    fn turn(&mut self, kind: TurnKind, data: Value) -> Step {
        if kind == TurnKind::Start {
            self.skipping = false;
            self.streamed.clear();
            return Step::Continue(Vec::new());
        }
        if kind == TurnKind::End {
            if self.skipping {
                self.skipping = false;
                return Step::Continue(Vec::new());
            }
            return Step::Done;
        }
        if kind == TurnKind::Abort {
            if self.skipping {
                self.skipping = false;
                return Step::Continue(Vec::new());
            }
            return Step::Aborted;
        }
        if self.skipping {
            return Step::Continue(Vec::new());
        }
        match kind {
            TurnKind::Text => {
                let Some(text) = string_field(&data, "text") else {
                    return Step::Continue(Vec::new());
                };
                self.streamed.push_str(&text);
                Step::Continue(vec![chunk_update(text)])
            }
            TurnKind::Think => match string_field(&data, "text") {
                Some(text) if !text.trim().is_empty() => Step::Continue(vec![
                    acp::SessionUpdate::AgentThoughtChunk(acp::ContentChunk::new(
                        acp::ContentBlock::Text(acp::TextContent::new(text)),
                    )),
                ]),
                _ => Step::Continue(Vec::new()),
            },
            TurnKind::Tool => {
                let name = string_field(&data, "name").unwrap_or_else(|| "tool".to_string());
                let arguments = string_field(&data, "arguments").unwrap_or_default();
                let id = self.next_id();
                self.calls.push(OpenCall {
                    name: name.clone(),
                    id: id.clone(),
                });
                let input: Value = serde_json::from_str(&arguments).unwrap_or(Value::Null);
                let mut call = acp::ToolCall::new(acp::ToolCallId::new(id), title(&name, &input))
                    .name(name.clone())
                    .kind(kind_of(&name))
                    .status(acp::ToolCallStatus::InProgress);
                if !input.is_null() {
                    call = call.raw_input(input);
                }
                Step::Continue(vec![acp::SessionUpdate::ToolCall(call)])
            }
            TurnKind::Result => {
                let name = string_field(&data, "name").unwrap_or_default();
                let id = self.close(&name);
                let output = string_field(&data, "output").unwrap_or_default();
                let failed = data.get("exit").and_then(Value::as_str) == Some("error");
                let status = if failed {
                    acp::ToolCallStatus::Failed
                } else {
                    acp::ToolCallStatus::Completed
                };
                let output = cut(&output, RESULT_LIMIT);
                let fields = acp::ToolCallUpdateFields::new()
                    .status(Some(status))
                    .content(vec![acp::ToolCallContent::from(acp::ContentBlock::Text(
                        acp::TextContent::new(output),
                    ))]);
                Step::Continue(vec![acp::SessionUpdate::ToolCallUpdate(
                    acp::ToolCallUpdate::new(acp::ToolCallId::new(id), fields),
                )])
            }
            // The message the turn sends arrives as a `message` frame, which is the one
            // place its text is shown.
            TurnKind::Send => Step::Continue(Vec::new()),
            TurnKind::Start | TurnKind::End | TurnKind::Abort => unreachable!("handled above"),
            TurnKind::Other(_) => Step::Continue(Vec::new()),
        }
    }

    fn next_id(&self) -> String {
        let number = self.counter.fetch_add(1, Ordering::SeqCst);
        format!("{}-{number}", self.session.0)
    }

    /// The call a result closes: the oldest one of that name still open, or a fresh id if
    /// the start was never seen (a stream that opened mid-call).
    fn close(&mut self, name: &str) -> String {
        if let Some(index) = self.calls.iter().position(|call| call.name == name) {
            return self.calls.remove(index).id;
        }
        self.next_id()
    }
}

/// The update that carries a piece of the bot's answer.
fn chunk_update(text: String) -> acp::SessionUpdate {
    acp::SessionUpdate::AgentMessageChunk(acp::ContentChunk::new(acp::ContentBlock::Text(
        acp::TextContent::new(text),
    )))
}

/// Whether the text already shown ends with `message`, compared the way a reader would:
/// whitespace does not matter, and neither does a difference at either end.
fn covers(streamed: &str, message: &str) -> bool {
    let message = normalize(message);
    !message.is_empty() && normalize(streamed).ends_with(&message)
}

fn normalize(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A tool call's title: the tool, and the one argument that says where or what.
fn title(name: &str, input: &Value) -> String {
    for key in ["command", "path", "file_path", "pattern", "glob", "query"] {
        if let Some(value) = input.get(key).and_then(Value::as_str) {
            return format!("{name}: {}", cut(value.lines().next().unwrap_or(value), 80));
        }
    }
    name.to_string()
}

/// What kind of thing a tool is, by the name the bot gives it.
fn kind_of(name: &str) -> acp::ToolKind {
    match name {
        "read" => acp::ToolKind::Read,
        "write" | "edit" => acp::ToolKind::Edit,
        "grep" | "find" => acp::ToolKind::Search,
        "bash" => acp::ToolKind::Execute,
        _ => acp::ToolKind::Other,
    }
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_string)
}

/// `text` cut to `limit` characters, with a note when it was.
fn cut(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let kept: String = text.chars().take(limit).collect();
    format!("{kept}\n[truncated: {} characters]", text.chars().count() - limit)
}

fn invalid(message: impl Into<String>) -> AcpError {
    AcpError::invalid_params().data(message.into())
}

fn internal(error: impl std::fmt::Display) -> AcpError {
    AcpError::internal_error().data(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_streamed_answer_and_the_message_that_repeats_it_are_one_answer() {
        assert!(covers("Let me look at it.\n\nIt is fine.", "It is fine."));
        assert!(covers("Let me look at it.", "Let me look at it."));
        assert!(!covers("", "the answer"));
        assert!(!covers("something else", "the answer"));
    }

    #[test]
    fn a_tool_call_says_what_it_is_doing() {
        let input = serde_json::json!({ "command": "cargo test -p tsukuyomi-acp\nand more" });
        assert_eq!(title("bash", &input), "bash: cargo test -p tsukuyomi-acp");
        assert_eq!(
            title("read", &serde_json::json!({ "path": "/tmp/x" })),
            "read: /tmp/x"
        );
        assert_eq!(title("custom", &Value::Null), "custom");
        assert_eq!(kind_of("edit"), acp::ToolKind::Edit);
        assert_eq!(kind_of("grep"), acp::ToolKind::Search);
        assert_eq!(kind_of("bash"), acp::ToolKind::Execute);
        assert_eq!(kind_of("other"), acp::ToolKind::Other);
    }

    #[test]
    fn an_aborted_turn_is_not_the_answer() {
        let mut follower = Follower::new(acp::SessionId::new("s"), false);
        assert!(matches!(
            follower.feed(SessionEvent::Turn {
                kind: TurnKind::Abort,
                data: serde_json::json!({ "why": "cancelled" }),
            }),
            Step::Aborted
        ));
    }

    #[test]
    fn the_previous_turns_lines_are_skipped_until_it_ends() {
        let mut follower = Follower::new(acp::SessionId::new("s"), true);
        let text = |text: &str| SessionEvent::Turn {
            kind: TurnKind::Text,
            data: serde_json::json!({ "text": text }),
        };
        assert!(matches!(
            follower.feed(text("not mine")),
            Step::Continue(updates) if updates.is_empty()
        ));
        assert!(matches!(
            follower.feed(SessionEvent::Turn {
                kind: TurnKind::End,
                data: Value::Null
            }),
            Step::Continue(updates) if updates.is_empty()
        ));
        assert!(matches!(
            follower.feed(SessionEvent::Turn {
                kind: TurnKind::Start,
                data: Value::Null
            }),
            Step::Continue(updates) if updates.is_empty()
        ));
        assert!(matches!(
            follower.feed(text("mine")),
            Step::Continue(updates) if updates.len() == 1
        ));
    }
}
