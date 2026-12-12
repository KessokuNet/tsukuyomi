//! OpenAI's `/v1`, on the HTTP endpoint beside A2A: the wire most clients already speak.
//!
//! `GET /v1/models`, `POST /v1/chat/completions` and `POST /v1/responses`, each with and
//! without `stream`. Nothing here runs a turn: a request becomes one arrival in a conversation
//! of the `openai` wire ([`Wire::sibling`]), the hub runs it as it runs every other, and the
//! turn's fragments ([`crate::channels::Hub::watch`]) are what leaves — Chat Completions'
//! `chat.completion.chunk`s, or the Responses API's typed events — as the model produces them.
//! A request that did not ask to stream is answered from the same fragments once the turn is
//! over, so the two shapes of one request say the same thing.
//!
//! # Which conversation a request continues
//!
//! The way pots answers it (`src/channels/openai/chat.ts`, `index.ts`), on a wire whose
//! contexts live under `openai:` and never under another platform's name:
//!
//! * **Chat Completions** is stateless: a client sends its whole history every time, so the
//!   conversation is a key — the `x-tsukuyomi-conversation` header (or pots' own
//!   `x-pots-conversation`), then a `conversation` field, then `prompt_cache_key`, then a hash
//!   of `user` and the first user message, which a replaying client sends unchanged for the
//!   life of a chat. The turn is told what the client added after its last assistant message.
//! * **Responses** names it: `conversation` (an id or `{"id"}`), else `previous_response_id`
//!   (the conversation the response it names was in), else `prompt_cache_key`. A request with
//!   none of them is a conversation of its own.
//!
//! The conversation keeps what the bot said; a client editing its own copy of the history
//! cannot rewrite it, only add to it. A client's system prompt or `instructions` ride beside
//! the bot's own prompt, never replacing it: they reach the turn as part of what the client
//! said, on the request that opens the conversation as the client sees it.
//!
//! # What is the agent's, and what is not here
//!
//! The tools are the agent's own. Its calls stream as they are written — on Responses as
//! `function_call` items named `tsukuyomi__<tool>` in the `tsukuyomi` namespace, so a client
//! that matches calls against its own registry cannot mistake one for its own; Chat Completions
//! has no place for a call the client must not run, and leaves them out, as pots does. A
//! client's own tools (`tools`, `role: "tool"`, `function_call_output`) are refused by name:
//! running them means pausing a turn on the client's answer, which the checkpoint rule does
//! not allow yet. Conversations and sessions (`/v1/conversations`, `/v1/sessions`)
//! are durable handles (0018): create, read, items and delete, with Responses
//! read/delete by id; `/v1/responses/compact` answers 501 until summary
//! compaction lands.
//!
//! One turn per conversation: a second request for a conversation this listener is already
//! answering is refused with 409 and `Retry-After`, not folded into the running turn. That
//! check is this listener's; another surface writing into the same context is queued by the
//! hub as usual. A client that goes away mid-stream leaves its turn running to its end: the
//! answer is the conversation's, whoever is still reading.

use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::StreamExt;
use futures::stream;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use tsukuyomi_store::Memories;

use crate::channels::{Answer, Arrival, Watch};
use crate::streaming::{ArtifactKind, Framer, TurnEvent};
use crate::wire::Wire;

/// How long a stream may be quiet before a comment says it is still alive.
pub const KEEPALIVE: Duration = Duration::from_secs(15);

/// The headers a client names its conversation with: ours, and pots' so a client set up for
/// pots keeps its conversations.
const CONVERSATION_HEADERS: [&str; 2] = ["x-tsukuyomi-conversation", "x-pots-conversation"];

/// The longest key taken from a client, in characters.
const LONGEST_KEY: usize = 200;

/// How many responses `previous_response_id` can still find.
const REMEMBERED_RESPONSES: usize = 1024;

/// The namespace a call of the agent's own is shown under on the Responses wire.
const OWN: &str = "tsukuyomi";

/// What the routes share.
struct Openai {
    wire: Wire,
    /// The one model this endpoint lists: the agent.
    model: String,
    created: u64,
    keepalive: Duration,
    /// The conversations a request on this listener is answering now.
    busy: Arc<Mutex<HashSet<String>>>,
    /// Which conversation each recent response was in, in process memory:
    /// a cache in front of the durable rows, used when there is a store
    /// behind it and the only record when there is not.
    responses: Mutex<VecDeque<(String, String)>>,
    /// Where conversations and responses are kept across restarts.
    /// `None` (a checkout without a store) keeps them in memory only,
    /// exactly as this listener always has.
    memories: Option<Memories>,
}

/// The `/v1` routes over `wire`, listing `model`.
pub fn router(wire: Wire, listed: impl Into<String>) -> Router {
    router_memories(wire, listed, None)
}

/// [`router`] over a store: conversations and responses kept across
/// restarts (`previous_response_id` durable).
pub fn router_memories(
    wire: Wire,
    listed: impl Into<String>,
    memories: Option<Memories>,
) -> Router {
    router_configured(wire, listed, memories, KEEPALIVE)
}

/// [`router`], with a keepalive of `keepalive` (a test's is short).
pub fn router_with(wire: Wire, listed: impl Into<String>, keepalive: Duration) -> Router {
    router_configured(wire, listed, None, keepalive)
}

pub(crate) fn router_configured(
    wire: Wire,
    listed: impl Into<String>,
    memories: Option<Memories>,
    keepalive: Duration,
) -> Router {
    // Not `model`: that is the handler for `/v1/models/{id}` below.
    let state = Arc::new(Openai {
        wire,
        model: listed.into(),
        created: now(),
        keepalive,
        busy: Arc::default(),
        responses: Mutex::new(VecDeque::new()),
        memories,
    });
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/models/{id}", get(model))
        .route("/v1/chat/completions", post(chat))
        .route("/v1/responses", post(responses))
        .route("/v1/responses/compact", post(compact))
        .route("/v1/responses/{id}", get(one_response))
        .route("/v1/responses/{id}", axum::routing::delete(delete_response))
        .route("/v1/conversations", post(create_conversation))
        .route("/v1/conversations/{id}", get(one_conversation))
        .route("/v1/conversations/{id}", axum::routing::delete(delete_conversation))
        .route("/v1/conversations/{id}/items", get(conversation_items))
        .route("/v1/sessions", post(create_conversation))
        .route("/v1/sessions/{id}", get(one_conversation))
        .route("/v1/sessions/{id}", axum::routing::delete(delete_conversation))
        .route("/v1/sessions/{id}/items", get(conversation_items))
        .with_state(state)
}

// ---- errors ------------------------------------------------------------------------------------

/// A request that cannot be served, as an OpenAI client reads one:
/// `{"error": {"message", "type", "param", "code"}}` under HTTP's own status.
#[derive(Debug)]
struct Refusal {
    status: StatusCode,
    message: String,
    kind: &'static str,
    param: Option<&'static str>,
    code: Option<&'static str>,
}

impl Refusal {
    fn invalid(message: impl Into<String>, param: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
            kind: "invalid_request_error",
            param: Some(param),
            code: None,
        }
    }

    fn code(mut self, code: &'static str) -> Self {
        self.code = Some(code);
        self
    }

    fn server(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: message.into(),
            kind: "server_error",
            param: None,
            code: None,
        }
    }

    fn body(&self) -> Value {
        json!({ "error": {
            "message": self.message,
            "type": self.kind,
            "param": self.param,
            "code": self.code,
        }})
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let mut response = (self.status, axum::Json(self.body())).into_response();
        if self.status == StatusCode::CONFLICT {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        response
    }
}

// ---- models ------------------------------------------------------------------------------------

async fn models(State(state): State<Arc<Openai>>) -> Response {
    axum::Json(json!({ "object": "list", "data": [state.listed()] })).into_response()
}

async fn model(State(state): State<Arc<Openai>>, Path(id): Path<String>) -> Response {
    if id == state.model {
        axum::Json(state.listed()).into_response()
    } else {
        not_listed(&id).into_response()
    }
}

fn not_listed(id: &str) -> Refusal {
    Refusal {
        status: StatusCode::NOT_FOUND,
        message: format!("The model `{id}` does not exist: GET /v1/models lists the one here"),
        kind: "invalid_request_error",
        param: Some("model"),
        code: Some("model_not_found"),
    }
}

impl Openai {
    fn listed(&self) -> Value {
        json!({ "id": self.model, "object": "model", "created": self.created, "owned_by": OWN })
    }

    /// The request's `model`, which must be the one listed.
    fn check_model(&self, body: &Map<String, Value>) -> Result<(), Refusal> {
        match body.get("model").and_then(Value::as_str) {
            None | Some("") => Err(Refusal::invalid(
                "\"model\" is required: the id GET /v1/models lists",
                "model",
            )),
            Some(id) if id == self.model => Ok(()),
            Some(id) => Err(not_listed(id)),
        }
    }

    /// Claim `key` for one request, or say it is answering one already.
    fn claim(&self, key: &str) -> Result<Busy, Refusal> {
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        if !busy.insert(key.to_string()) {
            return Err(Refusal {
                status: StatusCode::CONFLICT,
                message: "this conversation is answering another request; send this one when \
                          that one ends"
                    .to_string(),
                kind: "invalid_request_error",
                param: None,
                code: Some("conversation_busy"),
            });
        }
        Ok(Busy {
            key: key.to_string(),
            set: Arc::clone(&self.busy),
        })
    }

    /// Hand `text` to the conversation `key` and watch its turn.
    async fn watch(&self, key: &str, text: String) -> Result<Watch, Refusal> {
        let arrival = Arrival {
            message_id: None,
            person: None,
            text,
            addressed: true,
        };
        self.wire
            .watch(key, arrival)
            .await
            .map_err(|error| Refusal {
                status: StatusCode::SERVICE_UNAVAILABLE,
                message: error.to_string(),
                kind: "server_error",
                param: None,
                code: None,
            })
    }

    fn remember(&self, response: &str, key: &str) {
        let mut responses = self.responses.lock().unwrap_or_else(|p| p.into_inner());
        responses.push_back((response.to_string(), key.to_string()));
        if responses.len() > REMEMBERED_RESPONSES {
            responses.pop_front();
        }
    }

    fn conversation_of(&self, response: &str) -> Option<String> {
        let responses = self.responses.lock().unwrap_or_else(|p| p.into_inner());
        responses
            .iter()
            .rev()
            .find(|(id, _)| id == response)
            .map(|(_, key)| key.clone())
    }

    /// The conversation a response was in: memory first, then the durable
    /// row — so an id minted before a restart still resolves.
    async fn conversation_of_durable(&self, response: &str) -> Option<String> {
        if let Some(key) = self.conversation_of(response) {
            return Some(key);
        }
        let store = self.memories.as_ref()?;
        match store.response(response).await {
            Ok(Some(row)) => Some(row.conversation),
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, response, "a previous response could not be read from the store");
                None
            }
        }
    }

    /// The wire key a `conv_…` id stands for, when there is a store and
    /// the conversation exists. Anything else is its own key, as before.
    async fn wire_key_of(&self, conversation: &str) -> Option<String> {
        let store = self.memories.as_ref()?;
        match store.session(conversation).await {
            Ok(Some(session)) => Some(session.wire_key),
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, conversation, "a conversation could not be read from the store");
                None
            }
        }
    }

    /// Begin a durable response row; a store failure is logged and the turn
    /// runs unrecorded rather than not at all.
    async fn begin(
        &self,
        id: &str,
        wire_key: &str,
        session: Option<&str>,
        previous: Option<&str>,
    ) {
        if let Some(store) = &self.memories
            && let Err(error) = store
                .begin_response(id, wire_key, session, previous, &self.model)
                .await
        {
            tracing::warn!(%error, response = id, "a response could not be begun in the store");
        }
    }

}

/// A conversation this listener is answering, released when the answer is over — or when the
/// client hung up and the response was dropped.
struct Busy {
    key: String,
    set: Arc<Mutex<HashSet<String>>>,
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.key);
    }
}

// ---- shared ------------------------------------------------------------------------------------

/// Seconds since the epoch, as both wires write `created`.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default()
}

/// The body, as a JSON object, or a refusal that says why not.
fn object(body: &Bytes) -> Result<Map<String, Value>, Refusal> {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err(Refusal::invalid("the body is a JSON object", "body")),
        Err(error) => Err(Refusal::invalid(
            format!("the body is not JSON: {error}"),
            "body",
        )),
    }
}

/// A client's own tools are not run here: say so, rather than let the model believe it has
/// tools that will never answer.
fn refuse_tools(body: &Map<String, Value>) -> Result<(), Refusal> {
    match body.get("tools") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(tools)) if tools.is_empty() => Ok(()),
        Some(_) => Err(Refusal::invalid(
            "this endpoint runs the agent's own tools; a client's tools are not supported yet. \
             Send the request without \"tools\".",
            "tools",
        )
        .code("client_tools_unsupported")),
    }
}

/// The text of a message's `content`: a string, or the text of its parts.
fn content(value: Option<&Value>, param: &'static str) -> Result<String, Refusal> {
    match value {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(Value::Array(parts)) => {
            let mut text = String::new();
            for part in parts {
                match part.get("type").and_then(Value::as_str) {
                    Some("text" | "input_text" | "output_text") => {
                        if let Some(piece) = part.get("text").and_then(Value::as_str) {
                            text.push_str(piece);
                        }
                    }
                    Some("refusal") => {}
                    other => {
                        return Err(Refusal::invalid(
                            format!(
                                "a content part of type {} is not supported: this endpoint \
                                 reads text",
                                other.map_or("(none)".to_string(), |kind| format!("{kind:?}"))
                            ),
                            param,
                        ));
                    }
                }
            }
            Ok(text)
        }
        Some(_) => Err(Refusal::invalid(
            "\"content\" is a string or a list of parts",
            param,
        )),
    }
}

/// A key the client named, trimmed and cut to [`LONGEST_KEY`] characters.
fn named(raw: Option<&str>) -> Option<String> {
    let key = raw?.trim();
    (!key.is_empty()).then(|| key.chars().take(LONGEST_KEY).collect())
}

/// What the turn is told: the client's instructions on the request that opens a conversation,
/// then what the client said.
fn told(instructions: Option<String>, said: String) -> String {
    match instructions {
        Some(instructions) => format!("Instructions from the client:\n{instructions}\n\n{said}"),
        None => said,
    }
}

/// The documented estimate both wires report usage in: four characters a token, in the
/// caller's own units — what it sent and what it got back, not the context the turn read.
fn tokens(text_chars: usize) -> u64 {
    text_chars.div_ceil(4) as u64
}

/// One frame of a stream: an SSE event's name, when the wire names its events, and its data.
struct Frame {
    event: Option<&'static str>,
    data: String,
}

impl Frame {
    fn data(value: &Value) -> Self {
        Self {
            event: None,
            data: value.to_string(),
        }
    }

    fn named(event: &'static str, value: &Value) -> Self {
        Self {
            event: Some(event),
            data: value.to_string(),
        }
    }
}

/// One wire's writing of a turn: the frames it opens with, one fragment's frames, the frames
/// it ends with, and the whole answer for a request that did not stream.
trait Writer: Send + 'static {
    fn open(&mut self) -> Vec<Frame>;
    /// One canonical turn event (`crate::streaming`): this wire renders it.
    fn event(&mut self, event: TurnEvent) -> Vec<Frame>;
    fn end(&mut self, reply: Result<Arc<Answer>, String>) -> Vec<Frame>;
    fn body(&self) -> Result<Value, Refusal>;
}

/// The turn's answer, or why there is none, as a writer is told it.
async fn settled(
    reply: tokio::sync::oneshot::Receiver<crate::channels::Reply>,
) -> Result<Arc<Answer>, String> {
    match reply.await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(reason)) => Err(reason.to_string()),
        Err(_) => Err("the conversation ended before it answered".to_string()),
    }
}

/// A durable response to settle when its turn settles: where it is kept
/// and under which id. Threaded through `answer` so both the streamed and
/// whole paths settle the row the same way, once.
struct Settle {
    memories: Memories,
    id: String,
}

impl Settle {
    async fn finish(&self, status: &str, output: &Value) {
        if let Err(error) = self.memories.settle_response(&self.id, status, output.clone()).await {
            tracing::warn!(%error, response = %self.id, "a response's end was not kept");
        }
    }
}

/// Answer a request that did not stream: the turn, written in full, then the body.
async fn whole<W: Writer>(mut writer: W, watch: Watch, busy: Busy, settle: Option<Settle>) -> Response {
    let Watch {
        mut fragments,
        reply,
    } = watch;
    writer.open();
    let mut framer = Framer::new();
    while let Some(fragment) = fragments.recv().await {
        if let Some(event) = framer.frame(fragment) {
            writer.event(event);
        }
    }
    writer.end(settled(reply).await);
    if let Some(settle) = &settle
        && let Ok(body) = writer.body()
    {
        let status = body.get("status").and_then(Value::as_str).unwrap_or("completed");
        let output = body.get("output").cloned().unwrap_or(Value::Array(vec![]));
        settle.finish(status, &output).await;
    }
    drop(busy);
    match writer.body() {
        Ok(body) => axum::Json(body).into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

/// Answer a request that streams: every frame as it is written, a comment while the turn is
/// quiet, and the conversation released when the stream ends or is dropped.
fn streamed<W: Writer>(
    writer: W,
    watch: Watch,
    busy: Busy,
    keepalive: Duration,
    settle: Option<Settle>,
) -> Response {
    enum Phase {
        Open,
        Fragments,
        End,
        Done,
    }
    struct Streaming<W> {
        writer: W,
        watch: Option<Watch>,
        phase: Phase,
        _busy: Busy,
        settle: Option<Settle>,
        framer: Framer,
    }
    let state = Streaming {
        writer,
        watch: Some(watch),
        phase: Phase::Open,
        _busy: busy,
        settle,
        framer: Framer::new(),
    };
    let frames = stream::unfold(state, |mut state| async move {
        loop {
            match state.phase {
                Phase::Open => {
                    state.phase = Phase::Fragments;
                    return Some((state.writer.open(), state));
                }
                Phase::Fragments => {
                    let next = match state.watch.as_mut() {
                        Some(watch) => watch.fragments.recv().await,
                        None => None,
                    };
                    match next {
                        Some(fragment) => {
                            if let Some(event) = state.framer.frame(fragment) {
                                let frames = state.writer.event(event);
                                if !frames.is_empty() {
                                    return Some((frames, state));
                                }
                            }
                        }
                        None => state.phase = Phase::End,
                    }
                }
                Phase::End => {
                    state.phase = Phase::Done;
                    let reply = match state.watch.take() {
                        Some(watch) => settled(watch.reply).await,
                        None => Err("the stream was already ended".to_string()),
                    };
                    let frames = state.writer.end(reply);
                    if let Some(settle) = &state.settle
                        && let Ok(body) = state.writer.body()
                    {
                        let status =
                            body.get("status").and_then(Value::as_str).unwrap_or("completed");
                        let output = body.get("output").cloned().unwrap_or(Value::Array(vec![]));
                        settle.finish(status, &output).await;
                    }
                    return Some((frames, state));
                }
                Phase::Done => return None,
            }
        }
    })
    .flat_map(stream::iter)
    .map(|frame| {
        let event = Event::default().data(frame.data);
        Ok::<_, Infallible>(match frame.event {
            Some(name) => event.event(name),
            None => event,
        })
    });
    let mut response = Sse::new(frames)
        .keep_alive(KeepAlive::new().interval(keepalive).text("keepalive"))
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-cache"),
    );
    response
}

/// The request's frames, streamed or written whole as it asked.
async fn answer<W: Writer>(
    state: &Openai,
    writer: W,
    key: &str,
    text: String,
    stream: bool,
) -> Result<Response, Refusal> {
    answer_settled(state, writer, key, text, stream, None).await
}

/// [`answer`], settling a durable response row when the turn settles.
async fn answer_settled<W: Writer>(
    state: &Openai,
    writer: W,
    key: &str,
    text: String,
    stream: bool,
    settle: Option<Settle>,
) -> Result<Response, Refusal> {
    let busy = state.claim(key)?;
    let watch = state.watch(key, text).await?;
    Ok(if stream {
        streamed(writer, watch, busy, state.keepalive, settle)
    } else {
        whole(writer, watch, busy, settle).await
    })
}

// ---- chat completions --------------------------------------------------------------------------

/// What a chat request says, as far as the turn needs it.
#[derive(Debug)]
struct ChatRequest {
    key: String,
    text: String,
    stream: bool,
    include_usage: bool,
    /// Every character the client sent, for the usage it is told.
    sent: usize,
}

fn parse_chat(body: &Map<String, Value>, headers: &HeaderMap) -> Result<ChatRequest, Refusal> {
    refuse_tools(body)?;
    let Some(Value::Array(raw)) = body.get("messages") else {
        return Err(Refusal::invalid(
            "\"messages\" is a non-empty list",
            "messages",
        ));
    };
    if raw.is_empty() {
        return Err(Refusal::invalid(
            "\"messages\" is a non-empty list",
            "messages",
        ));
    }
    let mut messages = Vec::with_capacity(raw.len());
    for message in raw {
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "system" | "developer" | "user" | "assistant" | "tool") {
            return Err(Refusal::invalid(
                "a message's \"role\" is one of system, developer, user, assistant, tool",
                "messages",
            ));
        }
        messages.push((role, content(message.get("content"), "messages")?));
    }
    let sent = messages.iter().map(|(_, text)| text.chars().count()).sum();

    let last_assistant = messages.iter().rposition(|(role, _)| *role == "assistant");
    let fresh = &messages[last_assistant.map_or(0, |index| index + 1)..];
    if fresh.iter().any(|(role, _)| *role == "tool") {
        return Err(Refusal::invalid(
            "a `tool` message answers a client's tool call, and this endpoint runs no client \
             tools",
            "messages",
        )
        .code("client_tools_unsupported"));
    }
    let said: Vec<&str> = fresh
        .iter()
        .filter(|(role, text)| *role == "user" && !text.trim().is_empty())
        .map(|(_, text)| text.as_str())
        .collect();
    if said.is_empty() {
        return Err(Refusal::invalid(
            "\"messages\" adds nothing after the last assistant message: it needs a user message",
            "messages",
        ));
    }
    // The client's framing, on the request that opens the conversation as the client sees it:
    // a replay carries it every time, and the conversation already has it after the first.
    let instructions = last_assistant
        .is_none()
        .then(|| {
            messages
                .iter()
                .find(|(role, text)| {
                    matches!(*role, "system" | "developer") && !text.trim().is_empty()
                })
                .map(|(_, text)| text.trim().to_string())
        })
        .flatten();

    let header = CONVERSATION_HEADERS
        .iter()
        .find_map(|name| headers.get(*name).and_then(|value| value.to_str().ok()));
    let key = named(header)
        .or_else(|| named(body.get("conversation").and_then(Value::as_str)))
        .or_else(|| named(body.get("prompt_cache_key").and_then(Value::as_str)))
        .unwrap_or_else(|| {
            // `user` alone is a person, not one chat, so it stays inside the hash; the first
            // thing they said is what a replaying client sends unchanged.
            let user = body
                .get("user")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let first = messages
                .iter()
                .find(|(role, _)| *role == "user")
                .map_or("", |(_, text)| text.as_str());
            let digest = Sha256::digest(format!("{user}\u{0}{first}").as_bytes());
            digest[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect()
        });

    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let include_usage = stream
        && body
            .get("stream_options")
            .and_then(|options| options.get("include_usage"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    Ok(ChatRequest {
        key,
        text: told(instructions, said.join("\n\n")),
        stream,
        include_usage,
        sent,
    })
}

async fn chat(State(state): State<Arc<Openai>>, headers: HeaderMap, body: Bytes) -> Response {
    let served = async {
        let body = object(&body)?;
        state.check_model(&body)?;
        let request = parse_chat(&body, &headers)?;
        let writer = ChatWriter {
            id: format!("chatcmpl-{}", crate::id()),
            model: state.model.clone(),
            created: now(),
            include_usage: request.include_usage,
            sent: request.sent,
            text: String::new(),
            reasoning: String::new(),
            failed: None,
        };
        answer(&state, writer, &request.key, request.text, request.stream).await
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// A chat completion being written: `content` and `reasoning_content`, as chunks or whole.
struct ChatWriter {
    id: String,
    model: String,
    created: u64,
    include_usage: bool,
    sent: usize,
    text: String,
    reasoning: String,
    failed: Option<String>,
}

impl ChatWriter {
    fn chunk(&self, delta: Value, finish: Option<&str>) -> Frame {
        Frame::data(&json!({
            "id": self.id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.model,
            "choices": [{ "index": 0, "delta": delta, "logprobs": null, "finish_reason": finish }],
        }))
    }

    fn usage(&self) -> Value {
        let prompt = tokens(self.sent);
        let completion = tokens(self.text.chars().count() + self.reasoning.chars().count());
        json!({
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
        })
    }

    /// `text`, as the next piece of the content. A chunk that does not
    /// append starts a new model call's paragraph rather than gluing its
    /// first word to the last call's last one.
    fn say(&mut self, append: bool, text: String) -> Vec<Frame> {
        let mut text = text;
        if !append && !self.text.is_empty() {
            text.insert_str(0, "\n\n");
        }
        self.text.push_str(&text);
        vec![self.chunk(json!({ "content": text }), None)]
    }
}

impl Writer for ChatWriter {
    fn open(&mut self) -> Vec<Frame> {
        vec![self.chunk(json!({ "role": "assistant", "content": "" }), None)]
    }

    fn event(&mut self, event: TurnEvent) -> Vec<Frame> {
        match event {
            TurnEvent::Chunk {
                artifact: ArtifactKind::Answer,
                text,
                append,
                ..
            } => self.say(append, text),
            TurnEvent::Chunk {
                artifact: ArtifactKind::Reasoning,
                text,
                ..
            } => {
                self.reasoning.push_str(&text);
                vec![self.chunk(json!({ "reasoning_content": text }), None)]
            }
            // The agent's own calls: no place on this wire a client would not try to run.
            // The terminal events say nothing here; `end` writes them.
            _ => Vec::new(),
        }
    }

    fn end(&mut self, reply: Result<Arc<Answer>, String>) -> Vec<Frame> {
        match reply {
            Ok(answer) => {
                let mut frames = Vec::new();
                // Answered without a turn (a dedupe hit) still says what it answered.
                if self.text.is_empty() && !answer.text.is_empty() {
                    frames.extend(self.say(false, answer.text.clone()));
                }
                frames.push(self.chunk(json!({}), Some("stop")));
                if self.include_usage {
                    frames.push(Frame::data(&json!({
                        "id": self.id,
                        "object": "chat.completion.chunk",
                        "created": self.created,
                        "model": self.model,
                        "choices": [],
                        "usage": self.usage(),
                    })));
                }
                frames.push(Frame {
                    event: None,
                    data: "[DONE]".to_string(),
                });
                frames
            }
            Err(reason) => {
                let refusal = Refusal::server(reason.clone());
                self.failed = Some(reason);
                vec![
                    Frame::data(&refusal.body()),
                    Frame {
                        event: None,
                        data: "[DONE]".to_string(),
                    },
                ]
            }
        }
    }

    fn body(&self) -> Result<Value, Refusal> {
        if let Some(reason) = &self.failed {
            return Err(Refusal::server(reason.clone()));
        }
        let mut message = json!({ "role": "assistant", "content": self.text });
        if !self.reasoning.is_empty() {
            message["reasoning_content"] = json!(self.reasoning);
        }
        Ok(json!({
            "id": self.id,
            "object": "chat.completion",
            "created": self.created,
            "model": self.model,
            "choices": [{ "index": 0, "message": message, "logprobs": null, "finish_reason": "stop" }],
            "usage": self.usage(),
        }))
    }
}

// ---- responses ---------------------------------------------------------------------------------

/// What a Responses request says, as far as the turn needs it.
#[derive(Debug)]
struct ResponsesRequest {
    key: String,
    /// The created conversation (`conv_…`) this turn belongs to, when named.
    session: Option<String>,
    text: String,
    stream: bool,
    store: bool,
    previous: Option<String>,
    conversation: Option<String>,
    sent: usize,
}

async fn parse_responses(
    state: &Openai,
    body: &Map<String, Value>,
) -> Result<ResponsesRequest, Refusal> {
    refuse_tools(body)?;
    let mut items: Vec<(String, String)> = Vec::new();
    match body.get("input") {
        Some(Value::String(text)) => items.push(("user".to_string(), text.clone())),
        Some(Value::Array(list)) => {
            for item in list {
                match item.get("type").and_then(Value::as_str) {
                    None | Some("message") => {
                        let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                        items.push((role.to_string(), content(item.get("content"), "input")?));
                    }
                    Some("function_call_output") => {
                        return Err(Refusal::invalid(
                            "a function_call_output answers a client's tool call, and this \
                             endpoint runs no client tools",
                            "input",
                        )
                        .code("client_tools_unsupported"));
                    }
                    // What a client replays of an earlier response — its reasoning, the
                    // agent's own calls — is already the conversation's.
                    Some(_) => {}
                }
            }
        }
        _ => {
            return Err(Refusal::invalid(
                "\"input\" is a string or a list of items",
                "input",
            ));
        }
    }
    let sent = items.iter().map(|(_, text)| text.chars().count()).sum();

    let conversation = match body.get("conversation") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) => named(Some(id.as_str())),
        Some(Value::Object(object)) => named(object.get("id").and_then(Value::as_str)),
        Some(_) => {
            return Err(Refusal::invalid(
                "\"conversation\" is a conversation id or {\"id\": ...}",
                "conversation",
            ));
        }
    };
    let previous = body
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(str::to_string);
    if conversation.is_some() && previous.is_some() {
        return Err(Refusal::invalid(
            "use either conversation or previous_response_id, not both",
            "previous_response_id",
        ));
    }
    // A created conversation's `conv_…` id stands for its wire key;
    // anything else is its own key, as a stateless client expects.
    let conversation_key = match &conversation {
        Some(id) => match state.wire_key_of(id).await {
            Some(wire_key) => Some(wire_key),
            None => Some(id.clone()),
        },
        None => None,
    };
    let key = match (&conversation_key, &previous) {
        (Some(conversation), _) => conversation.clone(),
        (None, Some(previous)) => state
            .conversation_of_durable(previous)
            .await
            .ok_or_else(|| Refusal {
                status: StatusCode::NOT_FOUND,
                message: format!("Previous response with id '{previous}' not found."),
                kind: "invalid_request_error",
                param: Some("previous_response_id"),
                code: Some("previous_response_not_found"),
            })?,
        (None, None) => named(body.get("prompt_cache_key").and_then(Value::as_str))
            .unwrap_or_else(|| format!("response-{}", crate::id())),
    };
    // The created conversation this turn belongs to, when it named one by
    // its `conv_…` id — recorded on the response row for the items read.
    let session = conversation
        .as_ref()
        .filter(|id| id.starts_with("conv_"))
        .cloned();

    let last_assistant = items.iter().rposition(|(role, _)| role == "assistant");
    let fresh = &items[last_assistant.map_or(0, |index| index + 1)..];
    let said: Vec<&str> = fresh
        .iter()
        .filter(|(role, text)| role == "user" && !text.trim().is_empty())
        .map(|(_, text)| text.as_str())
        .collect();
    if said.is_empty() {
        return Err(Refusal::invalid(
            "\"input\" adds nothing after the last assistant message: it needs a user message",
            "input",
        ));
    }
    // A response that continues another already had the client's instructions.
    let instructions = body
        .get("instructions")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty() && previous.is_none() && last_assistant.is_none())
        .map(str::to_string);

    Ok(ResponsesRequest {
        key,
        session,
        text: told(instructions, said.join("\n\n")),
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        store: body.get("store").and_then(Value::as_bool).unwrap_or(true),
        previous,
        conversation,
        sent,
    })
}

async fn responses(State(state): State<Arc<Openai>>, body: Bytes) -> Response {
    let served = async {
        let body = object(&body)?;
        state.check_model(&body)?;
        let request = parse_responses(&state, &body).await?;
        let id = format!("resp_{}", crate::id());
        state.remember(&id, &request.key);
        let writer = ResponseWriter {
            id: id.clone(),
            model: state.model.clone(),
            created: now(),
            previous: request.previous.clone(),
            conversation: request.conversation.clone(),
            store: request.store,
            sent: request.sent,
            sequence: 0,
            status: "in_progress",
            output: Vec::new(),
            open: None,
            calls: Vec::new(),
            error: None,
        };
        // Durable from the first frame: begun in_progress before the turn
        // runs, settled by `answer_settled` when it ends. A client that
        // holds this id after a restart resolves it through the row.
        let settle = state.memories.clone().map(|memories| Settle {
            memories,
            id: id.clone(),
        });
        if request.store {
            state
                .begin(
                    &id,
                    &request.key,
                    request.session.as_deref(),
                    request.previous.as_deref(),
                )
                .await;
        }
        answer_settled(
            &state,
            writer,
            &request.key,
            request.text,
            request.stream,
            if request.store { settle } else { None },
        )
        .await
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

// ---- conversations & sessions -----------------------------------------------

/// The conversation body, as the API hands it back.
fn conversation_body(session: &tsukuyomi_store::Session) -> Value {
    json!({
        "id": session.id,
        "object": "conversation",
        "created_at": session.created_at.map(|at| at.timestamp() as u64).unwrap_or_else(now),
        "metadata": session.metadata,
    })
}

fn conversation_not_found(id: &str) -> Refusal {
    Refusal {
        status: StatusCode::NOT_FOUND,
        message: format!("Conversation {id} not found."),
        kind: "invalid_request_error",
        param: Some("conversation"),
        code: Some("conversation_not_found"),
    }
}

fn no_store() -> Refusal {
    Refusal {
        status: StatusCode::NOT_IMPLEMENTED,
        message: "conversations are kept in the store, and this listener has none".to_string(),
        kind: "invalid_request_error",
        param: None,
        code: Some("conversations_unavailable"),
    }
}

async fn load_session(state: &Openai, id: &str) -> Result<tsukuyomi_store::Session, Refusal> {
    let store = state.memories.as_ref().ok_or_else(no_store)?;
    store
        .session(id)
        .await
        .map_err(|error| Refusal::server(error.to_string()))?
        .ok_or_else(|| conversation_not_found(id))
}

/// `POST /v1/conversations` (and `/v1/sessions`): a durable handle onto a
/// fresh wire conversation, keyed by the id it mints.
async fn create_conversation(State(state): State<Arc<Openai>>, body: Bytes) -> Response {
    let served = async {
        let payload = if body.is_empty() { Map::new() } else { object(&body)? };
        let metadata = payload.get("metadata").cloned().unwrap_or_else(|| json!({}));
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        let id = format!("conv_{}", crate::id());
        let wire_key = format!("openai:{id}");
        let session = store
            .create_session(&id, &wire_key, metadata)
            .await
            .map_err(|error| Refusal::server(error.to_string()))?;
        Ok::<Response, Refusal>(axum::Json(conversation_body(&session)).into_response())
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `GET /v1/conversations/{id}` (and sessions).
async fn one_conversation(
    State(state): State<Arc<Openai>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let served = async {
        let session = load_session(&state, &id).await?;
        Ok::<Response, Refusal>(axum::Json(conversation_body(&session)).into_response())
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `DELETE /v1/conversations/{id}` (and sessions): the conversation and its
/// response rows go together.
async fn delete_conversation(
    State(state): State<Arc<Openai>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let served = async {
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        let was = store
            .delete_session(&id)
            .await
            .map_err(|error| Refusal::server(error.to_string()))?;
        if !was {
            return Err(conversation_not_found(&id));
        }
        Ok::<Response, Refusal>(
            axum::Json(json!({ "id": id, "object": "conversation.deleted", "deleted": true }))
                .into_response(),
        )
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `GET /v1/conversations/{id}/items` (and sessions): the wire items its
/// responses produced, oldest first.
async fn conversation_items(
    State(state): State<Arc<Openai>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let served = async {
        let session = load_session(&state, &id).await?;
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        let responses = store
            .responses_of(&session.wire_key)
            .await
            .map_err(|error| Refusal::server(error.to_string()))?;
        let items: Vec<Value> = responses
            .iter()
            .flat_map(|response| response.output.as_array().cloned().unwrap_or_default())
            .collect();
        Ok::<Response, Refusal>(
            axum::Json(json!({
                "object": "list",
                "data": items,
                "first_id": items.first().and_then(|item| item.get("id")).cloned().unwrap_or(Value::Null),
                "last_id": items.last().and_then(|item| item.get("id")).cloned().unwrap_or(Value::Null),
                "has_more": false,
            }))
            .into_response(),
        )
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

fn response_not_found(id: &str) -> Refusal {
    Refusal {
        status: StatusCode::NOT_FOUND,
        message: format!("Response {id} not found."),
        kind: "invalid_request_error",
        param: Some("response"),
        code: Some("response_not_found"),
    }
}

/// A stored response as the wire hands it back.
fn stored_shape(row: &tsukuyomi_store::StoredResponse) -> Value {
    let mut shape = json!({
        "id": row.id,
        "object": "response",
        "created_at": row.created_at.map(|at| at.timestamp()).unwrap_or(0),
        "status": row.status,
        "error": null,
        "incomplete_details": null,
        "instructions": null,
        "max_output_tokens": null,
        "model": row.model,
        "output": row.output,
        "parallel_tool_calls": true,
        "previous_response_id": row.previous,
        "reasoning": { "effort": null, "summary": null },
        "store": true,
        "temperature": 1,
        "text": { "format": { "type": "text" } },
        "tool_choice": "auto",
        "tools": [],
        "top_p": 1,
        "truncation": "disabled",
        "usage": null,
        "user": null,
        "metadata": {},
    });
    if let Some(conversation) = &row.session {
        // The store hands back the full record id; the client named it by
        // its bare `conv_…` key.
        let bare = conversation
            .strip_prefix("openai_conversation:")
            .unwrap_or(conversation);
        shape["conversation"] = json!({ "id": bare });
    }
    shape
}

/// `GET /v1/responses/{id}`: the stored response, shape and all.
async fn one_response(
    State(state): State<Arc<Openai>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let served = async {
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        let row = store
            .response(&id)
            .await
            .map_err(|error| Refusal::server(error.to_string()))?
            .ok_or_else(|| response_not_found(&id))?;
        Ok::<Response, Refusal>(axum::Json(stored_shape(&row)).into_response())
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `DELETE /v1/responses/{id}`.
async fn delete_response(
    State(state): State<Arc<Openai>>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let served = async {
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        let was = store
            .delete_response(&id)
            .await
            .map_err(|error| Refusal::server(error.to_string()))?;
        if !was {
            return Err(response_not_found(&id));
        }
        Ok::<Response, Refusal>(
            axum::Json(json!({ "id": id, "object": "response.deleted", "deleted": true }))
                .into_response(),
        )
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `POST /v1/responses/compact`: not yet — summarising a conversation into
/// a compaction item is summary compaction's slice, and pots 501s the same
/// route for the same reason (no compaction entry point behind the session
/// API). Saying so beats inventing a blob a client would feed back.
async fn compact() -> Response {
    Refusal {
        status: StatusCode::NOT_IMPLEMENTED,
        message: "compaction is not available from a session yet: it needs summary compaction behind the session API. Nothing was compacted.".to_string(),
        kind: "invalid_request_error",
        param: None,
        code: Some("not_implemented"),
    }
    .into_response()
}

/// The output item being written now.
enum Open {
    /// A message item at this index, being written.
    Message { index: usize },
    /// A reasoning item at this index.
    Reasoning { index: usize },
}

/// A response being written: its output items, and the typed events that build them.
struct ResponseWriter {
    id: String,
    model: String,
    created: u64,
    previous: Option<String>,
    conversation: Option<String>,
    store: bool,
    sent: usize,
    sequence: u64,
    status: &'static str,
    output: Vec<Value>,
    open: Option<Open>,
    /// The agent's calls being written: `(model call, part)` and their item's index.
    calls: Vec<((usize, usize), usize)>,
    error: Option<Value>,
}

impl ResponseWriter {
    /// One event, numbered.
    fn event(&mut self, kind: &'static str, mut fields: Value) -> Frame {
        fields["type"] = json!(kind);
        fields["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        Frame::named(kind, &fields)
    }

    fn item_id(prefix: &str) -> String {
        format!("{prefix}_{}", crate::id())
    }

    /// The response as it stands.
    fn shape(&self) -> Value {
        let mut shape = json!({
            "id": self.id,
            "object": "response",
            "created_at": self.created,
            "status": self.status,
            "error": self.error,
            "incomplete_details": null,
            "instructions": null,
            "max_output_tokens": null,
            "model": self.model,
            "output": self.output,
            "parallel_tool_calls": true,
            "previous_response_id": self.previous,
            "reasoning": { "effort": null, "summary": null },
            "store": self.store,
            "temperature": 1,
            "text": { "format": { "type": "text" } },
            "tool_choice": "auto",
            "tools": [],
            "top_p": 1,
            "truncation": "disabled",
            "usage": null,
            "user": null,
            "metadata": {},
        });
        if let Some(conversation) = &self.conversation {
            shape["conversation"] = json!({ "id": conversation });
        }
        if self.status != "in_progress" {
            shape["usage"] = self.usage();
        }
        if self.status == "completed" {
            shape["completed_at"] = json!(now());
        }
        shape
    }

    fn usage(&self) -> Value {
        let mut said = 0;
        let mut thought = 0;
        for item in &self.output {
            match item["type"].as_str() {
                Some("message") => {
                    said += item["content"][0]["text"]
                        .as_str()
                        .map_or(0, |t| t.chars().count());
                }
                Some("reasoning") => {
                    thought += item["summary"][0]["text"]
                        .as_str()
                        .map_or(0, |t| t.chars().count());
                }
                Some("function_call") => {
                    said += item["arguments"].as_str().map_or(0, |t| t.chars().count());
                }
                _ => {}
            }
        }
        let input = tokens(self.sent);
        let reasoning = tokens(thought);
        let output = tokens(said) + reasoning;
        json!({
            "input_tokens": input,
            "input_tokens_details": { "cached_tokens": 0 },
            "output_tokens": output,
            "output_tokens_details": { "reasoning_tokens": reasoning },
            "total_tokens": input + output,
        })
    }

    /// Close the item being written, with its done events.
    fn close(&mut self) -> Vec<Frame> {
        match self.open.take() {
            None => Vec::new(),
            Some(Open::Message { index, .. }) => {
                let item_id = self.output[index]["id"].clone();
                let text = self.output[index]["content"][0]["text"].clone();
                let part = json!({ "type": "output_text", "text": text, "annotations": [] });
                self.output[index]["status"] = json!("completed");
                let item = self.output[index].clone();
                vec![
                    self.event(
                        "response.output_text.done",
                        json!({ "item_id": item_id, "output_index": index, "content_index": 0, "text": text, "logprobs": [] }),
                    ),
                    self.event(
                        "response.content_part.done",
                        json!({ "item_id": item_id, "output_index": index, "content_index": 0, "part": part }),
                    ),
                    self.event(
                        "response.output_item.done",
                        json!({ "output_index": index, "item": item }),
                    ),
                ]
            }
            Some(Open::Reasoning { index }) => {
                self.output[index]["status"] = json!("completed");
                let item = self.output[index].clone();
                vec![self.event(
                    "response.output_item.done",
                    json!({ "output_index": index, "item": item }),
                )]
            }
        }
    }

    fn text(&mut self, append: bool, text: String) -> Vec<Frame> {
        let mut frames = Vec::new();
        let index = match self.open {
            Some(Open::Message { index }) if append => index,
            _ => {
                frames.extend(self.close());
                let index = self.output.len();
                let item = json!({
                    "id": Self::item_id("msg"),
                    "type": "message",
                    "status": "in_progress",
                    "role": "assistant",
                    "content": [],
                });
                let item_id = item["id"].clone();
                self.output.push(item.clone());
                self.open = Some(Open::Message { index });
                frames.push(self.event(
                    "response.output_item.added",
                    json!({ "output_index": index, "item": item }),
                ));
                let part = json!({ "type": "output_text", "text": "", "annotations": [] });
                self.output[index]["content"] = json!([part.clone()]);
                frames.push(self.event(
                    "response.content_part.added",
                    json!({ "item_id": item_id, "output_index": index, "content_index": 0, "part": part }),
                ));
                index
            }
        };
        let so_far = self.output[index]["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.output[index]["content"][0]["text"] = json!(so_far + &text);
        let item_id = self.output[index]["id"].clone();
        frames.push(self.event(
            "response.output_text.delta",
            json!({ "item_id": item_id, "output_index": index, "content_index": 0, "delta": text, "logprobs": [] }),
        ));
        frames
    }

    fn reasoning(&mut self, text: String) -> Vec<Frame> {
        let mut frames = Vec::new();
        let index = match self.open {
            Some(Open::Reasoning { index }) => index,
            _ => {
                frames.extend(self.close());
                let index = self.output.len();
                let item = json!({
                    "id": Self::item_id("rs"),
                    "type": "reasoning",
                    "status": "in_progress",
                    "summary": [],
                });
                self.output.push(item.clone());
                self.open = Some(Open::Reasoning { index });
                frames.push(self.event(
                    "response.output_item.added",
                    json!({ "output_index": index, "item": item }),
                ));
                self.output[index]["summary"] = json!([{ "type": "summary_text", "text": "" }]);
                index
            }
        };
        let so_far = self.output[index]["summary"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        self.output[index]["summary"][0]["text"] = json!(so_far + &text);
        let item_id = self.output[index]["id"].clone();
        frames.push(self.event(
            "response.reasoning_summary_text.delta",
            json!({ "item_id": item_id, "output_index": index, "summary_index": 0, "delta": text }),
        ));
        frames
    }

    /// The item a call of the agent's is written into, opened if this is its first fragment.
    fn call_item(&mut self, key: (usize, usize), name: &str, frames: &mut Vec<Frame>) -> usize {
        if let Some((_, index)) = self.calls.iter().find(|(seen, _)| *seen == key) {
            return *index;
        }
        frames.extend(self.close());
        let index = self.output.len();
        let item = json!({
            "id": Self::item_id("fc"),
            "type": "function_call",
            "status": "in_progress",
            "call_id": "",
            "name": format!("{OWN}__{name}"),
            "namespace": OWN,
            "arguments": "",
        });
        self.output.push(item.clone());
        self.calls.push((key, index));
        frames.push(self.event(
            "response.output_item.added",
            json!({ "output_index": index, "item": item }),
        ));
        index
    }
}

impl Writer for ResponseWriter {
    fn open(&mut self) -> Vec<Frame> {
        let shape = self.shape();
        vec![
            self.event("response.created", json!({ "response": shape })),
            self.event("response.in_progress", json!({ "response": shape })),
        ]
    }

    fn event(&mut self, event: TurnEvent) -> Vec<Frame> {
        match event {
            TurnEvent::Chunk {
                artifact: ArtifactKind::Answer,
                text,
                append,
                ..
            } => self.text(append, text),
            TurnEvent::Chunk {
                artifact: ArtifactKind::Reasoning,
                text,
                ..
            } => self.reasoning(text),
            TurnEvent::Chunk {
                artifact: ArtifactKind::ToolCall { call, part, name },
                text: piece,
                last: false,
                ..
            } => {
                let mut frames = Vec::new();
                let index = self.call_item((call, part), &name, &mut frames);
                let so_far = self.output[index]["arguments"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                self.output[index]["arguments"] = json!(so_far + &piece);
                let item_id = self.output[index]["id"].clone();
                frames.push(self.event(
                    "response.function_call_arguments.delta",
                    json!({ "item_id": item_id, "output_index": index, "delta": piece }),
                ));
                frames
            }
            TurnEvent::Chunk {
                artifact: ArtifactKind::ToolCall { call, part, name },
                text: arguments,
                last: true,
                call_id,
                ..
            } => {
                let mut frames = Vec::new();
                let index = self.call_item((call, part), &name, &mut frames);
                self.calls.retain(|(seen, _)| *seen != (call, part));
                let item = &mut self.output[index];
                item["call_id"] = json!(call_id.unwrap_or_default());
                item["name"] = json!(format!("{OWN}__{name}"));
                item["arguments"] = json!(arguments);
                item["status"] = json!("completed");
                let item = item.clone();
                let item_id = item["id"].clone();
                frames.push(self.event(
                    "response.function_call_arguments.done",
                    json!({ "item_id": item_id, "output_index": index, "arguments": arguments }),
                ));
                frames.push(self.event(
                    "response.output_item.done",
                    json!({ "output_index": index, "item": item }),
                ));
                frames
            }
            // The terminal events say nothing mid-stream; `end` writes them.
            _ => Vec::new(),
        }
    }

    fn end(&mut self, reply: Result<Arc<Answer>, String>) -> Vec<Frame> {
        let mut frames = self.close();
        match reply {
            Ok(answer) => {
                let said = self.output.iter().any(|item| item["type"] == "message");
                // Answered without a turn (a dedupe hit) still says what it answered.
                if !said && !answer.text.is_empty() {
                    frames.extend(self.text(false, answer.text.clone()));
                    frames.extend(self.close());
                }
                self.status = "completed";
                let shape = self.shape();
                frames.push(self.event("response.completed", json!({ "response": shape })));
            }
            Err(reason) => {
                self.status = "failed";
                self.error = Some(json!({ "code": "server_error", "message": reason }));
                let shape = self.shape();
                frames.push(self.event("response.failed", json!({ "response": shape })));
            }
        }
        frames
    }

    fn body(&self) -> Result<Value, Refusal> {
        match &self.error {
            Some(error) => Err(Refusal::server(
                error["message"]
                    .as_str()
                    .unwrap_or("the turn failed")
                    .to_string(),
            )),
            None => Ok(self.shape()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            _ => unreachable!(),
        }
    }

    #[test]
    fn a_chat_key_is_the_header_then_the_fields_then_a_hash_of_the_first_message() {
        let messages = json!([
            { "role": "system", "content": "be brief" },
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "hi" },
            { "role": "user", "content": [{ "type": "text", "text": "and again" }] },
        ]);
        let mut headers = HeaderMap::new();
        let plain = parse_chat(&body(json!({ "messages": messages })), &headers).unwrap();
        assert_eq!(plain.key.len(), 32, "a hash, as pots keys a chat");
        assert_eq!(
            plain.text, "and again",
            "only what came after the last answer"
        );

        // The same chat replayed one turn later keeps its key.
        let later = json!([
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "hi" },
            { "role": "user", "content": "and again" },
            { "role": "assistant", "content": "yes" },
            { "role": "user", "content": "third" },
        ]);
        assert_eq!(
            parse_chat(&body(json!({ "messages": later })), &headers)
                .unwrap()
                .key,
            plain.key
        );

        let cached = json!({ "messages": messages, "prompt_cache_key": "thread-1" });
        assert_eq!(
            parse_chat(&body(cached.clone()), &headers).unwrap().key,
            "thread-1"
        );
        headers.insert("x-pots-conversation", "named".parse().unwrap());
        assert_eq!(parse_chat(&body(cached), &headers).unwrap().key, "named");
    }

    #[test]
    fn the_clients_instructions_ride_with_the_first_turn_only() {
        let first = json!({ "messages": [
            { "role": "system", "content": "answer in French" },
            { "role": "user", "content": "hello" },
        ]});
        let told = parse_chat(&body(first), &HeaderMap::new()).unwrap().text;
        assert!(
            told.contains("answer in French") && told.ends_with("hello"),
            "{told}"
        );

        let later = json!({ "messages": [
            { "role": "system", "content": "answer in French" },
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "bonjour" },
            { "role": "user", "content": "again" },
        ]});
        assert_eq!(
            parse_chat(&body(later), &HeaderMap::new()).unwrap().text,
            "again"
        );
    }

    #[test]
    fn a_clients_tools_are_refused_by_name() {
        let tools = json!({ "messages": [{ "role": "user", "content": "hi" }],
                            "tools": [{ "type": "function", "function": { "name": "x" } }] });
        let refused = parse_chat(&body(tools), &HeaderMap::new()).unwrap_err();
        assert_eq!(refused.code, Some("client_tools_unsupported"));
    }

    #[test]
    fn a_new_model_call_starts_a_new_paragraph_on_the_chat_wire() {
        let mut writer = ChatWriter {
            id: "chatcmpl-1".into(),
            model: "m".into(),
            created: 0,
            include_usage: false,
            sent: 0,
            text: String::new(),
            reasoning: String::new(),
            failed: None,
        };
        writer.event(TurnEvent::Chunk {
            artifact: ArtifactKind::Answer,
            text: "looking".into(),
            append: false,
            last: false,
            call_id: None,
        });
        writer.event(TurnEvent::Chunk {
            artifact: ArtifactKind::Answer,
            text: "found".into(),
            append: false,
            last: false,
            call_id: None,
        });
        assert_eq!(writer.text, "looking\n\nfound");
    }
}
