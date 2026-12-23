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
//! # Stateless by default
//!
//! This endpoint is a router into the agent, not a conversation store.
//! A request mints a fresh ephemeral conversation of its own: nothing
//! about the turn is keyed, chained or recalled from what earlier
//! requests said. Continuity comes from the client replay itself,
//! carried as turns (below) — plus the agent's own memory, recalled per turn under a
//! shared scope, and the bot's prompt, personality included, which
//! every turn carries as on every other surface. `conversation` names a
//! created (`conv_…`) durable conversation only when it is one — that
//! opt-in keeps its wire key, checkpointed runs and structured answers,
//! behind the conversations API below. `previous_response_id` is
//! recorded and echoed, and resolves to a kept conversation only when
//! it points into a durable one, so a compacted conversation can be
//! continued by chaining from the compaction response; a stateless
//! response chains nowhere.
//!
//! A client's system prompt or `instructions` ride beside the bot's own
//! prompt, never replacing it: they reach the turn as part of what the
//! client said — on every stateless request, since nothing carries them
//! between requests, and on a durable conversation's opening request
//! only.
//!
//! # What is the agent's, and what is not here
//!
//! The tools are the agent's own, and a client may bring its own on either
//! wire: Responses declares them flat (`{"type": "function", "name": …}`),
//! Chat Completions under `function` (`{"type": "function", "function": …}`).
//! A client's tools are advertised to the model under a
//! `client__` prefix the client never sees, and answered by the client, never by the agent's
//! host: when the model calls one, the turn stops at that call — checkpointed with it still
//! open on a durable conversation, settled and carried in the replay on a stateless
//! one — and the response carries the call under the client's own name (`function_call` on
//! Responses, a `tool_calls` entry on Chat Completions). The agent's own calls are not the
//! client's to run, so neither wire shows them: a client that sees a `function_call` runs it,
//! whatever namespace it is tagged with. They stay in the conversation, the trace and the A2A
//! stream. One of the agent's own tools is not offered here at all: `task`. A task spawned
//! from an API turn would work in the background while its caller waits on the response,
//! and its end could never reach them, so these turns withhold it and the prompt sends the
//! model to the calling harness's tools instead — its filesystem, terminal, editing and
//! subagent tools act where the caller is working, so they win over the agent's own
//! overlapping tools; the rest of the agent's tools remain its to run. The
//! tool servers' tools are withheld the same way: a harness calling this
//! API brings its own filesystem and terminal tools, so what passes
//! through is the bot's internal tools — memory above all, so an API
//! client keeps the bot's memory and personality without the bot keeping
//! the API conversation. The client's next request answers the call it was given
//! with a `function_call_output` (Responses) or a `tool` message (Chat Completions): on a
//! durable conversation that resumes the checkpointed run by id; statelessly the result
//! rides in the replay as a tool-result turn in the run's history. A call is
//! written only once its id is known: both clients key the answer by it, and an item announced
//! with an empty id is answered with one. `DELETE /v1/responses/{id}`
//! (and `POST /v1/responses/{id}/cancel`) on a response still in progress cancels its turn:
//! the run stops at its next boundary and the row settles `cancelled` instead of deleting.
//! Conversations and sessions (`/v1/conversations`, `/v1/sessions`)
//! are durable handles (0018): create, read, items and delete, with Responses
//! read/delete by id; `/v1/responses/compact` runs a real summary compaction
//! for the named conversation (see [`compact`]). Response rows are kept
//! for read-back and cancel, settled beside the response rather than
//! ahead of it: storage is a log here, never a gate on the answer.
//!
//! One turn per conversation: a second request for a conversation this listener is already
//! answering is refused with 409 and `Retry-After`, not folded into the running turn. That
//! check is this listener's; another surface writing into the same context is queued by the
//! hub as usual. A client that goes away mid-turn — the response is dropped, which is how
//! a harness stops a turn — cancels it at its next boundary: nobody is reading, and tools
//! the caller stopped must not keep running. A run suspended on the client's tools has
//! already settled its response by then, and is left waiting for its answer.

use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::StreamExt;
use futures::stream;
use serde_json::{Map, Value, json};

use tsukuyomi_core::ToolDef;
use tsukuyomi_store::Memories;

use crate::channels::{
    Answer, Message, Role, TOOL_CALLS_METADATA_KEY, TOOL_CALL_ID_METADATA_KEY,
    TOOL_NAME_METADATA_KEY, Watch,
};
use crate::streaming::{ArtifactKind, Framer, TurnEvent};
use crate::wire::Wire;

/// How long a stream may be quiet before a comment says it is still alive.
pub const KEEPALIVE: Duration = Duration::from_secs(15);

/// The longest key taken from a client, in characters.
const LONGEST_KEY: usize = 200;

/// How many responses `previous_response_id` can still find.
const REMEMBERED_RESPONSES: usize = 1024;

/// The owner the model is listed under on both wires' `/v1/models`.
const OWN: &str = "tsukuyomi";

/// The prefix a client's own tool is advertised to the model under: the
/// model calls `client__<name>`, the wire shows `<name>`, and the two
/// registries — the client's and the agent's — can never collide on a name.
const CLIENT: &str = "client";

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
    /// The cancel flag of each recent response, in process memory: set by
    /// the cancel route, read by the writer settling that response, so a
    /// cancelled turn settles `cancelled` and never `failed`.
    cancels: Mutex<VecDeque<(String, Arc<AtomicBool>)>>,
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
        cancels: Mutex::new(VecDeque::new()),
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
        .route("/v1/responses/{id}/cancel", post(cancel_response))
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

    /// Hand `text` to the conversation `key` and watch its turn, bringing
    /// the sender's `offered` tools for the model to call and its
    /// `tool_answers` for calls an earlier turn presented, and withholding
    /// the `task` tool: a task spawned here would work in the background
    /// while the caller waits on this response, and its end could never
    /// reach them — children the API caller never asked for. The prompt
    /// for such a turn says so, and sends the model to the calling
    /// harness's tools instead where it offers them.
    async fn watch(
        &self,
        key: &str,
        text: String,
        offered: Vec<ToolDef>,
        tool_answers: Vec<(String, String)>,
        history: Vec<Message>,
    ) -> Result<Watch, Refusal> {
        let mut arrival = Message::say(text);
        arrival.offered = offered;
        arrival.tool_answers = tool_answers;
        arrival.history = history;
        arrival.withheld = vec![crate::tasks::TASK_TOOL.to_string()];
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

    /// Register `response`'s cancel flag, kept as long as responses are.
    fn remember_cancel(&self, response: &str, flag: Arc<AtomicBool>) {
        let mut cancels = self.cancels.lock().unwrap_or_else(|p| p.into_inner());
        cancels.push_back((response.to_string(), flag));
        if cancels.len() > REMEMBERED_RESPONSES {
            cancels.pop_front();
        }
    }

    /// The cancel flag of `response`, when this listener minted it.
    fn cancel_flag(&self, response: &str) -> Option<Arc<AtomicBool>> {
        let cancels = self.cancels.lock().unwrap_or_else(|p| p.into_inner());
        cancels
            .iter()
            .rev()
            .find(|(id, _)| id == response)
            .map(|(_, flag)| Arc::clone(flag))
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

/// A request carrying tools a conversation cannot use: say so, rather than let them be
/// silently dropped. Compaction runs no tools at all.
fn refuse_tools(body: &Map<String, Value>) -> Result<(), Refusal> {
    match body.get("tools") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(tools)) if tools.is_empty() => Ok(()),
        Some(_) => Err(Refusal::invalid(
            "compaction runs no tools. Send the request without \"tools\".",
            "tools",
        )
        .code("client_tools_unsupported")),
    }
}

/// A client's own tools, as the model is offered them: validated function
/// tools under the [`CLIENT`] prefix, beside the agent's own and answered by
/// the client alone. Both declarations are read: Responses' flat
/// `{"type": "function", "name": …}` and Chat Completions'
/// `{"type": "function", "function": {"name": …}}`, so a client that
/// mixes the two shapes is understood rather than half-served.
/// `tool_choice: "none"` offers nothing, as the client asked. Anything that
/// is not a plain function tool — a custom tool, a namespace, a hosted tool
/// like web search — is refused by name rather than half-advertised.
fn parse_client_tools(body: &Map<String, Value>) -> Result<Vec<ToolDef>, Refusal> {
    if body.get("tool_choice").and_then(Value::as_str) == Some("none") {
        return Ok(Vec::new());
    }
    let list = match body.get("tools") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(list)) => list,
        Some(_) => {
            return Err(Refusal::invalid(
                "\"tools\" is a list of tool definitions",
                "tools",
            ));
        }
    };
    let mut tools: Vec<ToolDef> = Vec::with_capacity(list.len());
    for tool in list {
        let kind = tool.get("type").and_then(Value::as_str);
        if !matches!(kind, None | Some("function")) {
            return Err(Refusal::invalid(
                format!(
                    "a tool of type {:?} is not supported: this endpoint reads function tools",
                    kind.unwrap_or_default()
                ),
                "tools",
            )
            .code("client_tools_unsupported"));
        }
        // Chat Completions nests the declaration under `function`; Responses
        // spells it on the tool itself. Read whichever is there.
        let declared = match tool.get("function") {
            Some(function @ Value::Object(_)) => function,
            _ => tool,
        };
        let Some(name) = declared
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.trim().is_empty())
        else {
            return Err(Refusal::invalid(
                "every tool names itself with a non-empty \"name\"",
                "tools",
            ));
        };
        let parameters = match declared.get("parameters") {
            None | Some(Value::Null) => json!({ "type": "object", "properties": {} }),
            Some(parameters @ Value::Object(_)) => parameters.clone(),
            Some(_) => {
                return Err(Refusal::invalid(
                    format!("tool {name:?} has a \"parameters\" that is not an object"),
                    "tools",
                ));
            }
        };
        let tool = ToolDef::new(
            format!("{CLIENT}__{name}"),
            declared
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            parameters,
        );
        if !tools.iter().any(|seen: &ToolDef| seen.name == tool.name) {
            tools.push(tool);
        }
    }
    Ok(tools)
}

/// The text of a `function_call_output`'s `output`: a string, the text of
/// its parts, or — a client answering with structured JSON — that JSON as
/// text, which is how the model would read it either way.
fn tool_output_text(item: &Value) -> Result<String, Refusal> {
    match item.get("output") {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(Value::Array(_)) => content(item.get("output"), "input"),
        Some(other) => Ok(other.to_string()),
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

/// What the turn is told: the client's instructions, then what the client said. A durable
/// conversation carries them from its opening request on; a stateless request carries them
/// itself, every time, because nothing server-side carries them between requests.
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
#[derive(Debug)]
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
#[derive(Clone)]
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

/// Owed when the client drops this response before its turn settles.
///
/// Dropping the response is how a harness says stop: it aborts its own
/// stream and tells us nothing else. So the drop flags the turn to stop
/// at its next boundary — synchronously, before the conversation's claim
/// is released, so a retry claiming the conversation cannot be the turn
/// the flag lands on — and settles a durable response row the dropped
/// writer will never settle, as `cancelled`.
///
/// A turn that settled disarms the guard first, so a response that simply
/// ended owes nothing; in particular a run suspended on the client's
/// tools has settled its response and is left waiting for its answer.
struct DropGuard {
    wire: Wire,
    key: String,
    settled: Arc<AtomicBool>,
    settle: Option<Settle>,
}

impl DropGuard {
    fn new(wire: Wire, key: &str, settle: Option<Settle>) -> Self {
        Self {
            wire,
            key: key.to_string(),
            settled: Arc::new(AtomicBool::new(false)),
            settle,
        }
    }

    /// The turn settled, and its row with it where one is kept: a later
    /// drop is just the response ending.
    fn disarm(&self) {
        self.settled.store(true, Ordering::SeqCst);
    }
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if self.settled.load(Ordering::SeqCst) {
            return;
        }
        self.wire.flag_cancel(&self.key);
        if let Some(settle) = &self.settle
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let settle = settle.clone();
            handle.spawn(async move {
                settle.finish("cancelled", &json!([])).await;
            });
        }
    }
}

/// Answer a request that did not stream: the turn, written in full, then the body.
/// Dropped by the client before that, it cancels the turn (see [`DropGuard`]).
async fn whole<W: Writer>(
    mut writer: W,
    watch: Watch,
    busy: Busy,
    settle: Option<Settle>,
    guard: DropGuard,
) -> Response {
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
        let status = body
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("completed")
            .to_owned();
        let output = body.get("output").cloned().unwrap_or(Value::Array(vec![]));
        // Stored, but never blocking: the row is a log of the turn, not
        // part of its answer, so its write runs beside the response
        // instead of ahead of it.
        let settle = settle.clone();
        tokio::spawn(async move {
            settle.finish(&status, &output).await;
        });
    }
    guard.disarm();
    drop(busy);
    match writer.body() {
        Ok(body) => axum::Json(body).into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

/// Answer a request that streams: every frame as it is written, a comment while the turn is
/// quiet, and the conversation released when the stream ends — or cancelled, when the
/// stream is dropped instead (see [`DropGuard`]).
fn streamed<W: Writer>(
    writer: W,
    watch: Watch,
    busy: Busy,
    keepalive: Duration,
    settle: Option<Settle>,
    guard: DropGuard,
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
        // Declared before `_busy`, so it drops — and flags the turn —
        // before the conversation's claim is released.
        _guard: DropGuard,
        _busy: Busy,
        settle: Option<Settle>,
        framer: Framer,
    }
    let state = Streaming {
        writer,
        watch: Some(watch),
        phase: Phase::Open,
        _guard: guard,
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
                        let status = body
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or("completed")
                            .to_owned();
                        let output = body.get("output").cloned().unwrap_or(Value::Array(vec![]));
                        // Stored, but never blocking (see `whole`).
                        let settle = settle.clone();
                        tokio::spawn(async move {
                            settle.finish(&status, &output).await;
                        });
                    }
                    state._guard.disarm();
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

/// The request's frames, streamed or written whole as it asked, settling a
/// durable response row when the turn settles.
async fn answer_settled<W: Writer>(
    state: &Openai,
    writer: W,
    key: &str,
    text: String,
    stream: bool,
    settle: Option<Settle>,
    offered: Vec<ToolDef>,
    tool_answers: Vec<(String, String)>,
    history: Vec<Message>,
) -> Result<Response, Refusal> {
    let busy = state.claim(key)?;
    let watch = state.watch(key, text, offered, tool_answers, history).await?;
    let guard = DropGuard::new(state.wire.clone(), key, settle.clone());
    Ok(if stream {
        streamed(writer, watch, busy, state.keepalive, settle, guard)
    } else {
        whole(writer, watch, busy, settle, guard).await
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
    /// The client's own tools, prefixed as the model is offered them.
    tools: Vec<ToolDef>,
    /// The replay before this request's fresh ask, as turns: the run's
    /// history, seeded whole instead of re-told as one merged message.
    history: Vec<Message>,
}

/// One turn of a stateless client's replay, as the client presented it.
///
/// A stateless request carries its whole history; rather than re-telling it
/// as one merged message, the replay is carried as turns — what was sent,
/// what the agent answered (with the calls it made), and the results that
/// answered them — and seeds the run's history verbatim. The prompt then
/// grows by turns and its prefix stands still across requests, which is
/// what provider prompt caching keys on; one merged blob re-told whole
/// each time caches nothing.
enum Replay {
    /// What the client said.
    User(String),
    /// What the assistant answered: its words (maybe none) and the calls it
    /// made, as `(call id, name, arguments)`.
    Agent {
        text: String,
        calls: Vec<(String, String, String)>,
    },
    /// A tool result answering `call` to `name`, when the replay named the
    /// tool beside the call that made it.
    Tool {
        text: String,
        call: String,
        name: Option<String>,
    },
}

/// A replayed call's name as the model was offered it: a tool the client
/// declared this request by that wire name was offered under the
/// `client__` prefix, so history must speak the prefixed name or the
/// model imitates the bare wire name from its own past turns and calls a
/// tool that does not exist in its catalogue ("unknown function").
fn model_name(name: &str, declared: &HashSet<String>) -> String {
    if declared.contains(name) {
        format!("{CLIENT}__{name}")
    } else {
        name.to_string()
    }
}

impl Replay {
    /// The turn as a canonical message, its call facts in metadata — the
    /// agent renders it back as the rig turn it was. Call names a client
    /// tool declared this request ride under their prefixed model name
    /// (see [`model_name`]); the agent's own calls keep theirs.
    fn canonical(&self, declared: &HashSet<String>) -> Message {
        match self {
            Self::User(text) => Message::say(text.clone()),
            Self::Agent { text, calls } => {
                let mut message = Message::say(text.clone());
                message.role = Role::Agent;
                if !calls.is_empty() {
                    message.metadata.insert(
                        TOOL_CALLS_METADATA_KEY.to_string(),
                        json!(calls
                            .iter()
                            .map(|(id, name, arguments)| json!({
                                "id": id,
                                "name": model_name(name, declared),
                                "arguments": serde_json::from_str::<Value>(arguments)
                                    .unwrap_or_else(|_| Value::String(arguments.clone())),
                            }))
                            .collect::<Vec<_>>()),
                    );
                }
                message
            }
            Self::Tool { text, call, name } => {
                let mut message = Message::say(text.clone());
                message
                    .metadata
                    .insert(TOOL_CALL_ID_METADATA_KEY.to_string(), json!(call));
                if let Some(name) = name {
                    message.metadata.insert(
                        TOOL_NAME_METADATA_KEY.to_string(),
                        json!(model_name(name, declared)),
                    );
                }
                message
            }
        }
    }

    /// The turn as the fresh ask renders it, when it rides in the prompt
    /// message itself: a tool result keeps its heading there, because a
    /// user message is not a tool result.
    fn as_ask(&self) -> String {
        match self {
            Self::User(text) | Self::Agent { text, .. } => text.clone(),
            Self::Tool { text, call, .. } => format!("[tool result for {call}]\n{text}"),
        }
    }
}

/// What a client call that was never answered rides as in the history:
/// the client was handed the call and produced no result for it — the
/// tool is not available in its session — so the model is told it failed
/// rather than calling into the void again.
const UNANSWERED_CALL: &str = "error: this tool call was not executed by the client (the tool is \
     not available in the client session). Do not repeat it unchanged; use another approach.";

/// The replay's history as canonical turns, up to `split`.
///
/// A call in that history no later turn answers — neither in the history
/// nor in the fresh ask that follows it — never ran on the client: it is
/// recorded right after its call as a failed tool result
/// ([`UNANSWERED_CALL`]), so the next model call reads an explicit
/// failure and retries differently instead of re-issuing a call into a
/// placeholder. (A durable conversation needs no such synthesis: its
/// suspended run simply stays waiting for the answer.)
fn replay_history(items: &[Replay], split: usize, declared: &HashSet<String>) -> Vec<Message> {
    let answered: std::collections::HashSet<&str> = items
        .iter()
        .filter_map(|item| match item {
            Replay::Tool { call, .. } => Some(call.as_str()),
            _ => None,
        })
        .collect();
    let mut history = Vec::with_capacity(split);
    for item in &items[..split] {
        history.push(item.canonical(declared));
        if let Replay::Agent { calls, .. } = item {
            for (id, name, _) in calls {
                if !answered.contains(id.as_str()) {
                    tracing::warn!(
                        tool = %name,
                        call = %id,
                        "a replayed client call was never answered; recording it as failed"
                    );
                    history.push(
                        Replay::Tool {
                            text: UNANSWERED_CALL.to_string(),
                            call: id.clone(),
                            name: Some(name.clone()),
                        }
                        .canonical(declared),
                    );
                }
            }
        }
    }
    history
}

/// Where a replay's history ends and its fresh ask begins: just after the
/// last turn the agent answered, counting its calls. Everything after is
/// what this request adds — a user message, or the results answering the
/// last calls — and everything up to it is history.
fn replay_split(items: &[Replay]) -> usize {
    items
        .iter()
        .rposition(|item| matches!(item, Replay::Agent { .. }))
        .map_or(0, |at| at + 1)
}

fn parse_chat(body: &Map<String, Value>) -> Result<ChatRequest, Refusal> {
    let tools = parse_client_tools(body)?;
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
    // Stateless: the replay is the conversation, carried as turns. Every
    // message becomes a replay turn — user words, assistant words with the
    // calls it made, and the results that answered them — so nothing a
    // kept server conversation would have carried is lost by not keeping
    // it, and the prompt grows by turns instead of one merged retelling.
    // System/developer framing rides separately, as the client's
    // instructions, while the replay has no assistant yet.
    let mut items: Vec<Replay> = Vec::with_capacity(raw.len());
    let mut sent = 0;
    let mut saw_assistant = false;
    let mut instructions: Option<String> = None;
    let mut call_names: std::collections::HashMap<String, String> = Default::default();
    for message in raw {
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "system" | "developer" | "user" | "assistant" | "tool") {
            return Err(Refusal::invalid(
                "a message's \"role\" is one of system, developer, user, assistant, tool",
                "messages",
            ));
        }
        let text = content(message.get("content"), "messages")?;
        sent += text.chars().count();
        match role {
            "system" | "developer" => {
                if instructions.is_none() && !saw_assistant && !text.trim().is_empty() {
                    instructions = Some(text.trim().to_string());
                }
            }
            "user" => {
                if !text.trim().is_empty() {
                    items.push(Replay::User(text));
                }
            }
            "assistant" => {
                saw_assistant = true;
                let mut calls: Vec<(String, String, String)> = Vec::new();
                if let Some(declared) = message.get("tool_calls").and_then(Value::as_array) {
                    for call in declared {
                        let function = call.get("function");
                        let name = function
                            .and_then(|function| function.get("name"))
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let arguments = function
                            .and_then(|function| function.get("arguments"))
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        sent += arguments.chars().count();
                        let id = call
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if !name.is_empty() {
                            call_names.insert(id.clone(), name.to_string());
                            calls.push((id, name.to_string(), arguments.to_string()));
                        }
                    }
                }
                if !text.trim().is_empty() || !calls.is_empty() {
                    items.push(Replay::Agent { text, calls });
                }
            }
            "tool" => {
                let call = message
                    .get("tool_call_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .unwrap_or("unknown")
                    .to_string();
                let name = call_names.get(&call).cloned();
                items.push(Replay::Tool { text, call, name });
            }
            _ => {}
        }
    }
    if items.is_empty() {
        return Err(Refusal::invalid(
            "\"messages\" adds nothing: it needs a user message or a tool result",
            "messages",
        ));
    }
    // The fresh ask is what follows the last turn the agent answered; a
    // replay that ends on one adds nothing to answer (as on the durable
    // Responses path, which refuses the same shape).
    let split = replay_split(&items);
    if split == items.len() {
        return Err(Refusal::invalid(
            "\"messages\" adds nothing after the last assistant message: it needs a user message \
             or the results of the calls an earlier response presented",
            "messages",
        ));
    }
    let declared: HashSet<String> = tools
        .iter()
        .map(|tool| {
            tool.name
                .strip_prefix(&format!("{CLIENT}__"))
                .unwrap_or(&tool.name)
                .to_string()
        })
        .collect();
    let history = replay_history(&items, split, &declared);
    let fresh = &items[split..];
    let asked: Vec<String> = fresh.iter().map(Replay::as_ask).collect();

    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let include_usage = stream
        && body
            .get("stream_options")
            .and_then(|options| options.get("include_usage"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    Ok(ChatRequest {
        // Stateless: a fresh conversation per request, never keyed by
        // anything the client sent. Continuity is the replay above plus
        // the agent's memory, not server-side state.
        key: format!("chat-{}", crate::id()),
        text: told(instructions, asked.join("\n\n")),
        history,
        stream,
        include_usage,
        sent,
        tools,
    })
}

async fn chat(State(state): State<Arc<Openai>>, body: Bytes) -> Response {
    let served = async {
        let body = object(&body)?;
        state.check_model(&body)?;
        let request = parse_chat(&body)?;
        let client_tools: HashSet<String> =
            request.tools.iter().map(|tool| tool.name.clone()).collect();
        let writer = ChatWriter {
            id: format!("chatcmpl-{}", crate::id()),
            model: state.model.clone(),
            created: now(),
            include_usage: request.include_usage,
            sent: request.sent,
            text: String::new(),
            reasoning: String::new(),
            failed: None,
            client_tools,
            calls: Vec::new(),
            tool_calls: Vec::new(),
        };
        answer_settled(
            &state,
            writer,
            &request.key,
            request.text,
            request.stream,
            None,
            request.tools,
            // Stateless: results ride in the replayed history itself
            // (see `parse_chat`), never as checkpoint answers.
            Vec::new(),
            request.history,
        )
        .await
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// A tool call being written: the tool's name as the model calls it, and
/// the argument text so far.
///
/// Held until the call is written in full, because only its last fragment
/// carries the call id, and both wires' clients key the tool result by that
/// id: an item announced with an empty one is answered with an empty one.
#[derive(Default)]
struct WritingCall {
    arguments: String,
    /// The argument fragments as the model wrote them, for a wire that
    /// streams them.
    pieces: Vec<String>,
}

impl WritingCall {
    /// Take one more argument fragment.
    fn grow(&mut self, piece: &str) {
        self.arguments.push_str(piece);
        self.pieces.push(piece.to_string());
    }
}

/// The call `key` in `calls`, opened if it is not there yet.
fn writing(
    calls: &mut Vec<((usize, usize), WritingCall)>,
    key: (usize, usize),
) -> &mut WritingCall {
    let at = match calls.iter().position(|(seen, _)| *seen == key) {
        Some(at) => at,
        None => {
            calls.push((key, WritingCall::default()));
            calls.len() - 1
        }
    };
    &mut calls[at].1
}

/// A chat completion being written: `content` and `reasoning_content`, as chunks or whole,
/// and the client's tool calls as `tool_calls`.
struct ChatWriter {
    id: String,
    model: String,
    created: u64,
    include_usage: bool,
    sent: usize,
    text: String,
    reasoning: String,
    failed: Option<String>,
    /// The client's own tools as the model calls them (`client__<name>`): the
    /// only calls this wire shows, since the agent's are not the client's to run.
    client_tools: HashSet<String>,
    /// Calls being written, by `(model call, part)`.
    calls: Vec<((usize, usize), WritingCall)>,
    /// The calls written so far, as `tool_calls` entries.
    tool_calls: Vec<Value>,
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
        let arguments: usize = self
            .tool_calls
            .iter()
            .filter_map(|call| call["function"]["arguments"].as_str())
            .map(|arguments| arguments.chars().count())
            .sum();
        let completion =
            tokens(self.text.chars().count() + self.reasoning.chars().count() + arguments);
        json!({
            "prompt_tokens": prompt,
            "completion_tokens": completion,
            "total_tokens": prompt + completion,
        })
    }

    /// The finish reason: a turn that stopped on a call the client runs is
    /// `tool_calls`; anything that reached its answer is `stop`.
    fn finish(&self) -> &'static str {
        if self.tool_calls.is_empty() {
            "stop"
        } else {
            "tool_calls"
        }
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
            TurnEvent::Chunk {
                artifact: ArtifactKind::ToolCall { call, part, name },
                text,
                last,
                call_id,
                ..
            } => {
                if !self.client_tools.contains(&name) {
                    // The agent's own call: no place on this wire a client would not
                    // try to run. The terminal events say nothing here; `end` writes them.
                    return Vec::new();
                }
                if !last {
                    writing(&mut self.calls, (call, part)).grow(&text);
                    return Vec::new();
                }
                let buffered = self
                    .calls
                    .iter()
                    .position(|(seen, _)| *seen == (call, part))
                    .map(|at| self.calls.remove(at).1)
                    .unwrap_or_default();
                let arguments = if text.is_empty() {
                    buffered.arguments
                } else {
                    text
                };
                let shown = name
                    .strip_prefix(&format!("{CLIENT}__"))
                    .unwrap_or(&name)
                    .to_string();
                let id = call_id.unwrap_or_default();
                self.tool_calls.push(json!({
                    "id": id.clone(),
                    "type": "function",
                    "function": { "name": shown.clone(), "arguments": arguments.clone() },
                }));
                let index = self.tool_calls.len() - 1;
                vec![self.chunk(
                    json!({ "tool_calls": [{
                        "index": index,
                        "id": id,
                        "type": "function",
                        "function": { "name": shown, "arguments": arguments },
                    }] }),
                    None,
                )]
            }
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
                frames.push(self.chunk(json!({}), Some(self.finish())));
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
        // OpenAI's own shape when a turn only called tools: no content, not "".
        let content = if self.text.is_empty() && !self.tool_calls.is_empty() {
            Value::Null
        } else {
            json!(self.text)
        };
        let mut message = json!({ "role": "assistant", "content": content });
        if !self.tool_calls.is_empty() {
            message["tool_calls"] = json!(self.tool_calls);
        }
        if !self.reasoning.is_empty() {
            message["reasoning_content"] = json!(self.reasoning);
        }
        Ok(json!({
            "id": self.id,
            "object": "chat.completion",
            "created": self.created,
            "model": self.model,
            "choices": [{ "index": 0, "message": message, "logprobs": null, "finish_reason": self.finish() }],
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
    /// The client's own tools, prefixed as the model is offered them.
    tools: Vec<ToolDef>,
    /// The tools as the client declared them, echoed on the response.
    tools_wire: Value,
    /// Results answering calls an earlier response presented, by call id.
    answers: Vec<(String, String)>,
    /// The replay before this request's fresh ask, as turns (stateless
    /// only; a durable conversation's history is the store's transcript).
    history: Vec<Message>,
}

async fn parse_responses(
    state: &Openai,
    body: &Map<String, Value>,
) -> Result<ResponsesRequest, Refusal> {
    let tools = parse_client_tools(body)?;
    let tools_wire = body
        .get("tools")
        .cloned()
        .unwrap_or_else(|| json!([]));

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
    // Recorded and echoed. A stateless request's previous response
    // resolves nowhere; one that points into a durable conversation
    // continues it, which is how a compacted conversation is carried on.
    let previous = body
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(str::to_string);
    // Stateless unless the client named a created conversation: a
    // `conv_…` id is the durable opt-in (its wire key, checkpointed
    // runs, structured answers); anything else is a fresh ephemeral
    // conversation whose prompt is the replay itself.
    let mut session = conversation
        .as_ref()
        .filter(|id| id.starts_with("conv_"))
        .cloned();
    // Chaining from a response that lives in a durable conversation
    // continues that conversation under its own wire key, whatever
    // shape the key was minted in.
    let mut resolved_key: Option<String> = None;
    if session.is_none()
        && let Some(previous) = &previous
        && let Some(key) = state.conversation_of_durable(previous).await
    {
        let bare = key.strip_prefix("openai:").unwrap_or(&key);
        if let Some(id) = named(Some(bare)).filter(|id| id.starts_with("conv_")) {
            session = Some(id);
            resolved_key = Some(key);
        }
    }
    let durable = session.is_some();
    let key = match &session {
        Some(id) => match resolved_key {
            Some(key) => key,
            None => match state.wire_key_of(id).await {
                Some(wire_key) => wire_key,
                None => id.clone(),
            },
        },
        None => format!("response-{}", crate::id()),
    };

    let mut answers_at: Vec<(usize, String, String)> = Vec::new();
    let mut items: Vec<(String, String)> = Vec::new();
    let mut lines: Vec<String> = Vec::new();
    // The stateless replay as turns (see `Replay`): built beside the
    // durable path's lines and items, which share the same walk.
    let mut replay: Vec<Replay> = Vec::new();
    let mut call_names: std::collections::HashMap<String, String> = Default::default();
    let mut input_instructions: Option<String> = None;
    let mut saw_assistant_item = false;
    // Where the assistant last spoke on this wire, counting every item (its
    // calls too, which are not messages): what came after it is this
    // request's, and an older exchange replayed in the input is not. The
    // durable path's slice-and-answers reading.
    let mut last_assistant = None;
    match body.get("input") {
        Some(Value::String(text)) => {
            items.push(("user".to_string(), text.clone()));
            if !text.trim().is_empty() {
                lines.push(format!("User: {text}"));
                replay.push(Replay::User(text.clone()));
            }
        }
        Some(Value::Array(list)) => {
            for (at, item) in list.iter().enumerate() {
                match item.get("type").and_then(Value::as_str) {
                    None | Some("message") => {
                        let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                        if role == "assistant" {
                            last_assistant = Some(at);
                            saw_assistant_item = true;
                        }
                        let text = content(item.get("content"), "input")?;
                        if !text.trim().is_empty() {
                            let label = match role {
                                "user" => "User",
                                "assistant" => "Assistant",
                                other => other,
                            };
                            lines.push(format!("{label}: {text}"));
                            match role {
                                "assistant" => replay.push(Replay::Agent {
                                    text: text.clone(),
                                    calls: Vec::new(),
                                }),
                                "system" | "developer" => {
                                    if input_instructions.is_none() && !saw_assistant_item {
                                        input_instructions =
                                            Some(text.trim().to_string());
                                    }
                                }
                                _ => replay.push(Replay::User(text.clone())),
                            }
                        }
                        items.push((role.to_string(), text));
                    }
                    Some("function_call_output") => {
                        let output = tool_output_text(item)?;
                        let call_id = item
                            .get("call_id")
                            .and_then(Value::as_str)
                            .filter(|id| !id.trim().is_empty());
                        lines.push(format!(
                            "[tool result for {}]\n{output}",
                            call_id.unwrap_or("unknown")
                        ));
                        replay.push(Replay::Tool {
                            text: output.clone(),
                            call: call_id.unwrap_or("unknown").to_string(),
                            name: call_id.and_then(|id| call_names.get(id)).cloned(),
                        });
                        if durable {
                            let call_id = call_id.ok_or_else(|| {
                                Refusal::invalid(
                                    "a function_call_output names the call it answers \
                                     with \"call_id\"",
                                    "input",
                                )
                            })?;
                            answers_at.push((at, call_id.to_string(), output));
                        }
                    }
                    Some("function_call") => {
                        last_assistant = Some(at);
                        saw_assistant_item = true;
                        let name = item.get("name").and_then(Value::as_str).unwrap_or_default();
                        let arguments =
                            item.get("arguments").and_then(Value::as_str).unwrap_or_default();
                        let call = item
                            .get("call_id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string();
                        if !name.is_empty() {
                            lines.push(format!("[assistant called {name}({arguments})]"));
                            call_names.insert(call.clone(), name.to_string());
                            replay.push(Replay::Agent {
                                text: String::new(),
                                calls: vec![(call, name.to_string(), arguments.to_string())],
                            });
                        }
                    }
                    // What a client replays of an earlier response — its
                    // reasoning, the agent's own calls — is already the
                    // conversation's; it still marks where the assistant
                    // spoke last.
                    Some("reasoning") => last_assistant = Some(at),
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

    let (text, answers, sent, history) = if durable {
        let answers: Vec<(String, String)> = answers_at
            .into_iter()
            .filter(|(at, _, _)| last_assistant.is_none_or(|last| *at > last))
            .map(|(_, id, output)| (id, output))
            .collect();
        let sent = items
            .iter()
            .map(|(_, text)| text.chars().count())
            .sum::<usize>()
            + answers
                .iter()
                .map(|(_, text)| text.chars().count())
                .sum::<usize>();
        let last_message = items.iter().rposition(|(role, _)| role == "assistant");
        let fresh = &items[last_message.map_or(0, |index| index + 1)..];
        let said: Vec<&str> = fresh
            .iter()
            .filter(|(role, text)| role == "user" && !text.trim().is_empty())
            .map(|(_, text)| text.as_str())
            .collect();
        // A turn that only answers earlier calls adds no user message and
        // needs none: the checkpointed run it resumes is still carrying the
        // conversation, and the answers are what it was waiting on.
        if said.is_empty() && answers.is_empty() {
            return Err(Refusal::invalid(
                "\"input\" adds nothing after the last assistant message: it needs a user message \
                 or the results of the calls an earlier response presented",
                "input",
            ));
        }
        // A response that continues another already had the client's instructions.
        let instructions = body
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty() && previous.is_none() && last_message.is_none())
            .map(str::to_string);
        (told(instructions, said.join("\n\n")), answers, sent, Vec::new())
    } else {
        if lines.is_empty() {
            return Err(Refusal::invalid(
                "\"input\" adds nothing: it needs a user message or a tool result",
                "input",
            ));
        }
        // The fresh ask is what follows the last turn the agent answered;
        // the replay before it rides as history, turn by turn.
        let split = replay_split(&replay);
        if split == replay.len() {
            return Err(Refusal::invalid(
                "\"input\" adds nothing after the last assistant message: it needs a user message \
                 or the results of the calls an earlier response presented",
                "input",
            ));
        }
        let declared: HashSet<String> = tools
            .iter()
            .map(|tool| {
                tool.name
                    .strip_prefix(&format!("{CLIENT}__"))
                    .unwrap_or(&tool.name)
                    .to_string()
            })
            .collect();
        let history = replay_history(&replay, split, &declared);
        let fresh = &replay[split..];
        let asked: Vec<String> = fresh.iter().map(Replay::as_ask).collect();
        let sent = lines.iter().map(|line| line.chars().count()).sum();
        // Stateless keeps nothing between requests, so the client's
        // instructions ride this request too, replayed turns and all:
        // dropping them once the replay contained an assistant turn
        // would silently un-instruct every later turn. A system message
        // in the input itself is the same framing, before any assistant
        // turn spoils it.
        let instructions = body
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
            .or(input_instructions);
        (told(instructions, asked.join("\n\n")), Vec::new(), sent, history)
    };

    Ok(ResponsesRequest {
        key,
        session,
        text,
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        store: body.get("store").and_then(Value::as_bool).unwrap_or(true),
        previous,
        conversation,
        sent,
        tools,
        tools_wire,
        answers,
        history,
    })
}

async fn responses(State(state): State<Arc<Openai>>, body: Bytes) -> Response {
    let served = async {
        let body = object(&body)?;
        state.check_model(&body)?;
        let request = parse_responses(&state, &body).await?;
        let id = format!("resp_{}", crate::id());
        state.remember(&id, &request.key);
        // The cancel route flags this response through here; the writer
        // reads it when the turn settles, so a cancelled turn settles
        // `cancelled` rather than `failed`.
        let cancelled = Arc::new(AtomicBool::new(false));
        state.remember_cancel(&id, Arc::clone(&cancelled));
        let client_tools: HashSet<String> =
            request.tools.iter().map(|tool| tool.name.clone()).collect();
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
            client_tools,
            tools_wire: request.tools_wire.clone(),
            cancelled,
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
            request.tools,
            request.answers,
            request.history,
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

/// Cancel the response `id` if it is still in progress, answering its
/// shape as `cancelled`.
///
/// The turn is flagged to stop at its next boundary and its writer settles
/// the row `cancelled` when it does; a run left checkpointed and waiting
/// (suspended on the client's tools) is cleared here, and because nobody
/// is driving it, the row is settled here too. A response that already
/// settled is answered through `settled` and left alone: cancelling what
/// is over changes nothing.
async fn cancel_in_flight(
    state: &Openai,
    id: &str,
    row: &tsukuyomi_store::StoredResponse,
) -> Result<Response, Refusal> {
    if let Some(flag) = state.cancel_flag(id) {
        flag.store(true, Ordering::SeqCst);
    }
    let live = state
        .wire
        .cancel(&row.conversation)
        .await
        .map_err(|error| Refusal::server(error.to_string()))?;
    let mut shape = stored_shape(row);
    shape["status"] = json!("cancelled");
    if !live {
        let store = state.memories.as_ref().ok_or_else(no_store)?;
        store
            .settle_response(id, "cancelled", row.output.clone())
            .await
            .map_err(|error| Refusal::server(error.to_string()))?;
    }
    Ok(axum::Json(shape).into_response())
}

/// `DELETE /v1/responses/{id}`: a response still in progress is cancelled
/// and settled `cancelled` (see [`cancel_in_flight`]); one that settled is
/// deleted, as before.
async fn delete_response(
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
        if row.status == "in_progress" {
            return cancel_in_flight(&state, &id, &row).await;
        }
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

/// `POST /v1/responses/{id}/cancel`: cancel the response if it is still in
/// progress, answering it `cancelled`; one that settled is answered as it
/// stands.
async fn cancel_response(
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
        if row.status == "in_progress" {
            return cancel_in_flight(&state, &id, &row).await;
        }
        Ok::<Response, Refusal>(axum::Json(stored_shape(&row)).into_response())
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
}

/// `POST /v1/responses/compact`: summarize the named conversation now and
/// answer with the compaction as a response: a `compaction` output item
/// carrying the summary text and the span it replaced, so a client can see
/// what was folded away and continue with `previous_response_id` set to this
/// response. The summary is recorded server-side (0022) and the next turn
/// reads summary + recent entries; the transcript itself is untouched. This
/// is a manual trigger, so it is forced: a conversation that already fits the
/// kept tail is still summarized down to its newest kept message.
///
/// The conversation is named as a Responses request names it — `conversation`,
/// else `previous_response_id`, else `prompt_cache_key` — and there is no
/// stateless variant: a body carrying only `input` history is refused by
/// name, because this endpoint compacts the server-side conversation, which
/// a client replaying its own copy cannot rewrite. A conversation with no
/// span to summarize (a single message, or no cut that can head the kept
/// tail) answers completed with an empty output, and `compacted: false`.
async fn compact(State(state): State<Arc<Openai>>, body: Bytes) -> Response {
    let served = async {
        let body = object(&body)?;
        state.check_model(&body)?;
        refuse_tools(&body)?;
        if matches!(body.get("input"), Some(Value::Array(items)) if !items.is_empty())
            && body.get("conversation").is_none()
            && body.get("previous_response_id").is_none()
            && body.get("prompt_cache_key").is_none()
        {
            return Err(Refusal::invalid(
                "compacting needs the conversation it belongs to: name it with \
                 \"conversation\" or \"previous_response_id\". This endpoint compacts \
                 the server-side conversation; a replayed \"input\" history is not adopted.",
                "conversation",
            ));
        }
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
        let key = match (&conversation, &previous) {
            (Some(id), _) => match state.wire_key_of(id).await {
                Some(wire_key) => wire_key,
                None => id.clone(),
            },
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
                .ok_or_else(|| {
                    Refusal::invalid(
                        "nothing names the conversation to compact: give \"conversation\" \
                         or \"previous_response_id\"",
                        "conversation",
                    )
                })?,
        };
        // One compaction at a time for a conversation this listener is
        // answering, as one turn at a time: the second caller is refused
        // rather than folded into the first's summary.
        let _busy = state.claim(&key)?;
        let id = format!("resp_{}", crate::id());
        state.remember(&id, &key);
        // The wire names contexts under `openai:`; a created conversation's
        // key already carries it, and the wire adds it again — so the bare
        // name is what the wire is handed.
        let bare = key.strip_prefix("openai:").unwrap_or(&key);
        let store = body.get("store").and_then(Value::as_bool).unwrap_or(true);
        if store {
            state
                .begin(
                    &id,
                    &key,
                    conversation
                        .as_ref()
                        .filter(|id| id.starts_with("conv_"))
                        .map(String::as_str),
                    previous.as_deref(),
                )
                .await;
        }
        let compacted = match state.wire.compact(bare).await.map_err(|error| match error {
            crate::channels::CompactError::Busy(message) => Refusal {
                status: StatusCode::CONFLICT,
                message,
                kind: "invalid_request_error",
                param: None,
                code: Some("conversation_busy"),
            },
            crate::channels::CompactError::Failed(message) => Refusal {
                status: StatusCode::BAD_GATEWAY,
                message: format!(
                    "the conversation was not compacted: {message}. Nothing was folded away."
                ),
                kind: "server_error",
                param: None,
                code: Some("compaction_failed"),
            },
        }) {
            Ok(compacted) => compacted,
            Err(refusal) => {
                if store
                    && let Some(memories) = &state.memories
                    && let Err(error) = memories
                        .settle_response(&id, "failed", json!([]))
                        .await
                {
                    tracing::warn!(%error, response = id, "a failed compact response could not be settled in the store");
                }
                return Err(refusal);
            }
        };
        let output: Vec<Value> = compacted
            .summary
            .iter()
            .map(|summary| {
                json!({
                    "id": format!("cmp_{}", crate::id()),
                    "type": "compaction",
                    "status": "completed",
                    "summary": summary.text,
                    "from": summary.from,
                    "through": summary.through,
                    "tokens_before": summary.before,
                    "tokens_after": summary.after,
                })
            })
            .collect();
        let mut shape = json!({
            "id": id,
            "object": "response",
            "created_at": now(),
            "status": "completed",
            "error": null,
            "incomplete_details": null,
            "instructions": null,
            "max_output_tokens": null,
            "model": state.model,
            "output": output,
            "parallel_tool_calls": true,
            "previous_response_id": previous,
            "reasoning": { "effort": null, "summary": null },
            "store": store,
            "temperature": 1,
            "text": { "format": { "type": "text" } },
            "tool_choice": "auto",
            "tools": [],
            "top_p": 1,
            "truncation": "disabled",
            "usage": {
                "input_tokens": compacted.usage.input_tokens.unwrap_or_default(),
                "output_tokens": compacted.usage.output_tokens.unwrap_or_default(),
                "total_tokens": compacted.usage.total_tokens.unwrap_or_default(),
            },
            "user": null,
            "metadata": {},
        });
        if let Some(id) = &conversation {
            shape["conversation"] = json!({ "id": id });
        }
        if store
            && let Some(memories) = &state.memories
            && let Err(error) = memories
                .settle_response(&id, "completed", shape["output"].clone())
                .await
        {
            tracing::warn!(%error, response = id, "a compact response could not be settled in the store");
        }
        Ok::<Response, Refusal>(axum::Json(shape).into_response())
    };
    served.await.unwrap_or_else(IntoResponse::into_response)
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
    /// The agent's and the client's calls being written: `(model call, part)`
    /// and the arguments so far, held until the call is written in full.
    calls: Vec<((usize, usize), WritingCall)>,
    error: Option<Value>,
    /// The client's own tools as the model calls them (`client__<name>`):
    /// shown on this wire under the client's bare name. The agent's calls are
    /// not the client's to run and are left out.
    client_tools: HashSet<String>,
    /// The tools as the client declared them, echoed in every shape.
    tools_wire: Value,
    /// Set by the cancel route while this response runs.
    cancelled: Arc<AtomicBool>,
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
            "tools": self.tools_wire,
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

    /// Whether `name` — as the model calls it — is one of the client's own.
    fn is_client(&self, name: &str) -> bool {
        self.client_tools.contains(name)
    }

    /// A client call's name as this wire shows it: the bare name the client
    /// declared, never the [`CLIENT`] prefix it is advertised under.
    fn shown_name(name: &str) -> String {
        name.strip_prefix(&format!("{CLIENT}__"))
            .unwrap_or(name)
            .to_string()
    }

    /// Write a call in full, as the events that build its item.
    ///
    /// The item is announced only now, and not at the call's first fragment:
    /// its id arrives with its last one, and a client keys the tool result by
    /// that id. An item announced with an empty `call_id` is answered with an
    /// empty one, and that answer can never meet the call.
    fn write_call(
        &mut self,
        key: (usize, usize),
        name: &str,
        arguments: String,
        call_id: Option<String>,
    ) -> Vec<Frame> {
        let buffered = self
            .calls
            .iter()
            .position(|(seen, _)| *seen == key)
            .map(|at| self.calls.remove(at).1)
            .unwrap_or_default();
        let mut frames = self.close();
        let index = self.output.len();
        let item = json!({
            "id": Self::item_id("fc"),
            "type": "function_call",
            "status": "in_progress",
            "call_id": call_id.unwrap_or_default(),
            "name": Self::shown_name(name),
            "arguments": "",
        });
        let item_id = item["id"].clone();
        self.output.push(item.clone());
        frames.push(self.event(
            "response.output_item.added",
            json!({ "output_index": index, "item": item }),
        ));
        if buffered.pieces.is_empty() {
            if !arguments.is_empty() {
                frames.push(self.argument_delta(index, &item_id, &arguments));
            }
        } else {
            for piece in &buffered.pieces {
                frames.push(self.argument_delta(index, &item_id, piece));
            }
            // The fragments a client accumulates must add up to the call's
            // text; a provider that streamed less than it settled is made
            // whole here rather than left short.
            let streamed: String = buffered.pieces.concat();
            if let Some(rest) = arguments.strip_prefix(&streamed)
                && !rest.is_empty()
            {
                frames.push(self.argument_delta(index, &item_id, rest));
            }
        }
        self.output[index]["arguments"] = json!(arguments);
        self.output[index]["status"] = json!("completed");
        let item = self.output[index].clone();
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

    /// One argument fragment of the call at `index`.
    fn argument_delta(&mut self, index: usize, item_id: &Value, delta: &str) -> Frame {
        self.event(
            "response.function_call_arguments.delta",
            json!({ "item_id": item_id, "output_index": index, "delta": delta }),
        )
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
                // The agent's own call: no place on this wire the client would run.
                if !self.is_client(&name) {
                    return Vec::new();
                }
                writing(&mut self.calls, (call, part)).grow(&piece);
                Vec::new()
            }
            TurnEvent::Chunk {
                artifact: ArtifactKind::ToolCall { call, part, name },
                text: arguments,
                last: true,
                call_id,
                ..
            } => {
                if !self.is_client(&name) {
                    return Vec::new();
                }
                self.write_call((call, part), &name, arguments, call_id)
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
                if self.cancelled.load(Ordering::SeqCst) {
                    // Cancelled from outside: the turn settled at its
                    // boundary without finishing, which this wire reads as
                    // `cancelled`, not as a failure.
                    self.status = "cancelled";
                    let shape = self.shape();
                    frames.push(
                        self.event("response.canceled", json!({ "response": shape })),
                    );
                } else {
                    self.status = "failed";
                    self.error =
                        Some(json!({ "code": "server_error", "message": reason }));
                    let shape = self.shape();
                    frames.push(
                        self.event("response.failed", json!({ "response": shape })),
                    );
                }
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
    fn a_chat_request_is_stateless_and_carries_the_replay() {
        let messages = json!([
            { "role": "system", "content": "be brief" },
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "hi" },
            { "role": "user", "content": [{ "type": "text", "text": "and again" }] },
        ]);
        let plain = parse_chat(&body(json!({ "messages": messages.clone() }))).unwrap();
        assert!(plain.key.starts_with("chat-"), "fresh per request: {}", plain.key);
        // The replay before the fresh ask rides as history turns, whole;
        // the prompt message is only what this request adds.
        let said: Vec<(Role, String)> = plain
            .history
            .iter()
            .map(|item| (item.role, item.text()))
            .collect();
        assert_eq!(
            said,
            vec![(Role::User, "hello".to_string()), (Role::Agent, "hi".to_string())],
            "history turns: {:?}",
            plain.history
        );
        assert!(
            plain.text.ends_with("and again") && !plain.text.contains("hello"),
            "only the fresh ask, instructed: {}",
            plain.text
        );

        // A replay that adds nothing after the assistant turn is refused,
        // as the durable path refuses the same shape.
        let stalled = json!({ "messages": [
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "hi" },
        ]});
        assert!(parse_chat(&body(stalled)).is_err(), "no fresh ask, no turn");

        // The same chat replayed again gets a fresh key, not the old one:
        // continuity is the replay itself, not a kept conversation.
        let again = parse_chat(&body(json!({ "messages": messages }))).unwrap();
        assert_ne!(again.key, plain.key);
    }

    #[test]
    fn a_stateless_clients_instructions_ride_every_request() {
        // Stateless keeps nothing between requests, so the system prompt the
        // client resends with its replay is the only copy there is: it rides
        // every request, first and later alike.
        let first = json!({ "messages": [
            { "role": "system", "content": "answer in French" },
            { "role": "user", "content": "hello" },
        ]});
        let told = parse_chat(&body(first)).unwrap().text;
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
        let told = parse_chat(&body(later)).unwrap().text;
        assert!(
            told.contains("answer in French") && told.ends_with("again"),
            "instructions ride again, replay after: {told}"
        );
    }

    #[test]
    fn a_chat_request_reads_client_tools_and_embeds_tool_results() {
        let round_trip = json!({
            "messages": [
                { "role": "user", "content": "look it up" },
                { "role": "assistant", "content": null, "tool_calls": [
                    { "id": "call_1", "type": "function",
                      "function": { "name": "lookup", "arguments": "{\"q\": 1}" } }] },
                { "role": "tool", "tool_call_id": "call_1", "content": "found" },
            ],
            // The nested declaration Chat Completions uses.
            "tools": [{ "type": "function",
                        "function": { "name": "lookup",
                                      "parameters": { "type": "object" } } }],
        });
        let parsed = parse_chat(&body(round_trip)).expect("a tool round trip");
        assert_eq!(parsed.tools[0].name, "client__lookup");
        // The call rides in history as the assistant turn that made it,
        // its arguments as declared; the result is this request's ask.
        assert_eq!(parsed.history.len(), 2, "{:?}", parsed.history);
        assert_eq!(parsed.history[1].role, Role::Agent);
        assert_eq!(
            parsed.history[1].metadata[TOOL_CALLS_METADATA_KEY][0]["id"],
            "call_1"
        );
        // Under the name the model was offered it, not the wire name:
        // history imitating the bare name is what produced
        // "unknown function" calls against the prefixed catalogue.
        assert_eq!(
            parsed.history[1].metadata[TOOL_CALLS_METADATA_KEY][0]["name"],
            "client__lookup"
        );
        assert_eq!(
            parsed.history[1].metadata[TOOL_CALLS_METADATA_KEY][0]["arguments"]["q"],
            1
        );
        assert_eq!(parsed.text, "[tool result for call_1]\nfound", "{}", parsed.text);

        // A finished exchange stays in the replay as turns: the result a
        // tool-result turn naming its call and tool, the answer after it.
        let later = json!({
            "tools": [{ "type": "function",
                        "function": { "name": "lookup", "parameters": { "type": "object" } } }],
            "messages": [
            { "role": "user", "content": "look it up" },
            { "role": "assistant", "content": null, "tool_calls": [
                { "id": "call_1", "type": "function",
                  "function": { "name": "lookup", "arguments": "{}" } }] },
            { "role": "tool", "tool_call_id": "call_1", "content": "found" },
            { "role": "assistant", "content": "it was found" },
            { "role": "user", "content": "thanks" },
        ]});
        let parsed = parse_chat(&body(later)).expect("a replay");
        assert!(parsed.text.ends_with("thanks"), "{}", parsed.text);
        assert_eq!(parsed.history.len(), 4, "{:?}", parsed.history);
        assert_eq!(parsed.history[2].text(), "found");
        assert_eq!(
            parsed.history[2].metadata[TOOL_CALL_ID_METADATA_KEY],
            "call_1"
        );
        assert_eq!(
            parsed.history[2].metadata[TOOL_NAME_METADATA_KEY],
            "client__lookup"
        );
        assert_eq!(parsed.history[3].text(), "it was found");

        // An unnamed result still rides, headed unknown, rather than
        // failing a replay it cannot be paired in anyway.
        let unnamed = json!({ "messages": [
            { "role": "assistant", "content": "hi" },
            { "role": "tool", "content": "found" },
        ]});
        let parsed = parse_chat(&body(unnamed)).expect("a tolerant replay");
        assert!(parsed.text.contains("[tool result for unknown]"), "{}", parsed.text);

        // A call the client never answered — handed over, then skipped or
        // unrun in its session — rides in history as a failed result, so
        // the model retries from an explicit failure, not a placeholder.
        let unanswered = json!({
            "tools": [{ "type": "function",
                        "function": { "name": "lookup", "parameters": { "type": "object" } } }],
            "messages": [
            { "role": "user", "content": "look it up" },
            { "role": "assistant", "content": null, "tool_calls": [
                { "id": "call_9", "type": "function",
                  "function": { "name": "lookup", "arguments": "{}" } }] },
            { "role": "user", "content": "thanks" },
        ]});
        let parsed = parse_chat(&body(unanswered)).expect("a replay with a skipped call");
        assert!(parsed.text.ends_with("thanks"), "{}", parsed.text);
        assert_eq!(parsed.history.len(), 3, "{:?}", parsed.history);
        assert!(parsed.history[2].text().contains("not executed by the client"));
        assert_eq!(parsed.history[2].metadata[TOOL_CALL_ID_METADATA_KEY], "call_9");
        assert_eq!(
            parsed.history[2].metadata[TOOL_NAME_METADATA_KEY],
            "client__lookup"
        );
    }

    #[test]
    fn a_clients_tools_are_offered_under_the_client_prefix() {
        let offered = parse_client_tools(&body(json!({
            "tools": [{ "type": "function", "name": "lookup", "description": "look it up",
                        "parameters": { "type": "object", "properties": { "q": { "type": "string" } } } }],
        })))
        .expect("a plain function tool");
        assert_eq!(offered.len(), 1);
        assert_eq!(offered[0].name, "client__lookup");
        assert_eq!(offered[0].description, "look it up");

        // Chat Completions nests the declaration; the same tool is read there.
        let nested = parse_client_tools(&body(json!({
            "tools": [{ "type": "function",
                        "function": { "name": "lookup", "description": "look it up" } }],
        })))
        .expect("a nested function tool");
        assert_eq!(nested[0].name, "client__lookup");
        assert_eq!(nested[0].description, "look it up");

        let none = parse_client_tools(&body(json!({
            "tool_choice": "none",
            "tools": [{ "type": "function", "name": "lookup" }],
        })))
        .expect("tool_choice none still parses");
        assert!(
            none.is_empty(),
            "a client that chose none is offered nothing"
        );

        let custom = parse_client_tools(&body(json!({
            "tools": [{ "type": "custom", "name": "lookup" }],
        })));
        assert!(custom.is_err(), "a non-function tool is refused by name");
    }

    fn sample_writer(client_tools: HashSet<String>, cancelled: Arc<AtomicBool>) -> ResponseWriter {
        ResponseWriter {
            id: "resp_test".to_string(),
            model: "test".to_string(),
            created: 0,
            previous: None,
            conversation: None,
            store: true,
            sent: 4,
            sequence: 0,
            status: "in_progress",
            output: Vec::new(),
            open: None,
            calls: Vec::new(),
            error: None,
            client_tools,
            tools_wire: json!([{ "type": "function", "name": "lookup" }]),
            cancelled,
        }
    }

    /// One argument chunk of the call at part 0, through the Responses writer.
    fn call_event(
        writer: &mut ResponseWriter,
        name: &str,
        text: &str,
        last: bool,
        call_id: Option<&str>,
    ) -> Vec<Frame> {
        <ResponseWriter as Writer>::event(
            writer,
            TurnEvent::Chunk {
                artifact: ArtifactKind::ToolCall {
                    call: 1,
                    part: 0,
                    name: name.to_string(),
                },
                text: text.to_string(),
                append: false,
                last,
                call_id: call_id.map(str::to_string),
            },
        )
    }

    fn called(writer: &mut ResponseWriter, name: &str, call_id: &str) {
        let frames = call_event(writer, name, "{\"q\": 1}", true, Some(call_id));
        assert!(!frames.is_empty(), "the call is written to the wire");
    }

    /// Regression (Zed, 2026-12-21): a function call's
    /// `response.output_item.added` carried `call_id: ""`, because the id
    /// only arrives with the call's last fragment. Zed keys its tool result by
    /// the added item's id and never updates it, so it answered with an empty
    /// `call_id` and the whole next request was refused. The item is announced
    /// once its id is known.
    #[test]
    fn a_calls_item_is_announced_with_its_call_id() {
        let mut writer = sample_writer(
            HashSet::from(["client__lookup".to_string()]),
            Arc::new(AtomicBool::new(false)),
        );
        let early = call_event(&mut writer, "client__lookup", "{\"q\":", false, None);
        assert!(
            early.is_empty(),
            "nothing is announced before the id is known"
        );
        let frames = call_event(&mut writer, "client__lookup", "{\"q\": 1}", true, Some("call_1"));
        let added = frames
            .iter()
            .find(|frame| frame.event == Some("response.output_item.added"))
            .expect("the item is announced");
        let data: Value = serde_json::from_str(&added.data).expect("a JSON event");
        assert_eq!(data["item"]["call_id"], "call_1");
        assert_eq!(data["item"]["arguments"], "");
        let deltas: Vec<Value> = frames
            .iter()
            .filter(|frame| frame.event == Some("response.function_call_arguments.delta"))
            .map(|frame| serde_json::from_str(&frame.data).expect("a JSON event"))
            .collect();
        assert_eq!(
            deltas
                .iter()
                .map(|delta| delta["delta"].as_str().unwrap())
                .collect::<String>(),
            "{\"q\": 1}",
            "the held fragments are written in order after the item"
        );
    }

    #[test]
    fn only_the_clients_call_is_on_the_responses_wire() {
        // The round-trip shape a client runs its tool from: its bare name and
        // the call id it answers by.
        let mut client = sample_writer(
            HashSet::from(["client__lookup".to_string()]),
            Arc::new(AtomicBool::new(false)),
        );
        called(&mut client, "client__lookup", "call_1");
        let body = client.body().expect("a response shape");
        let item = &body["output"][0];
        assert_eq!(item["type"], "function_call");
        assert_eq!(item["name"], "lookup");
        assert_eq!(item["call_id"], "call_1");
        assert_eq!(body["tools"][0]["name"], "lookup", "tools echo as declared");

        // The agent's own call is not the client's to run: a client runs every
        // function_call it is shown, so it is not shown (Zed, 2026-12-22).
        let mut own = sample_writer(HashSet::new(), Arc::new(AtomicBool::new(false)));
        let frames = call_event(&mut own, "bash", "{}", true, Some("call_2"));
        assert!(frames.is_empty(), "not on the wire: {frames:?}");
        assert!(
            own.body().expect("a response shape")["output"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_cancelled_turn_settles_cancelled_not_failed() {
        let mut writer = sample_writer(HashSet::new(), Arc::new(AtomicBool::new(true)));
        let frames = writer.end(Err("the turn failed".to_string()));
        assert!(
            frames.iter().any(|frame| frame.event == Some("response.canceled")),
            "the stream says cancelled: {:?}",
            frames.iter().map(|frame| frame.data.clone()).collect::<Vec<_>>()
        );
        let body = writer.body().expect("cancelled is a shape, not an error");
        assert_eq!(body["status"], "cancelled");
    }

    fn chat_writer(client_tools: &[&str]) -> ChatWriter {
        ChatWriter {
            id: "chatcmpl-1".into(),
            model: "m".into(),
            created: 0,
            include_usage: false,
            sent: 0,
            text: String::new(),
            reasoning: String::new(),
            failed: None,
            client_tools: client_tools.iter().map(|name| name.to_string()).collect(),
            calls: Vec::new(),
            tool_calls: Vec::new(),
        }
    }

    fn call(name: &str, text: &str, last: bool, call_id: Option<&str>) -> TurnEvent {
        TurnEvent::Chunk {
            artifact: ArtifactKind::ToolCall {
                call: 1,
                part: 0,
                name: name.to_string(),
            },
            text: text.to_string(),
            append: false,
            last,
            call_id: call_id.map(str::to_string),
        }
    }

    #[test]
    fn a_clients_call_is_a_tool_call_on_the_chat_wire_and_an_own_call_is_left_out() {
        let mut writer = chat_writer(&["client__lookup"]);
        assert!(
            writer
                .event(call("client__lookup", "{\"q\":", false, None))
                .is_empty(),
            "held until its id is known"
        );
        let frames = writer.event(call("client__lookup", "{\"q\": 1}", true, Some("call_1")));
        let data: Value = serde_json::from_str(&frames[0].data).expect("a JSON chunk");
        let written = &data["choices"][0]["delta"]["tool_calls"][0];
        assert_eq!(written["id"], "call_1");
        assert_eq!(
            written["function"]["name"], "lookup",
            "the client's own name"
        );
        assert_eq!(written["function"]["arguments"], "{\"q\": 1}");
        assert_eq!(writer.finish(), "tool_calls");

        // The agent's own call is not the client's to run: it is not on this wire.
        assert!(
            writer
                .event(call("say", "{}", true, Some("call_2")))
                .is_empty()
        );
        assert_eq!(writer.tool_calls.len(), 1);

        let body = writer.body().expect("a chat completion");
        let message = &body["choices"][0]["message"];
        assert_eq!(message["content"], Value::Null, "no words, no content");
        assert_eq!(message["tool_calls"][0]["id"], "call_1");
        assert_eq!(body["choices"][0]["finish_reason"], "tool_calls");
    }

    #[test]
    fn a_new_model_call_starts_a_new_paragraph_on_the_chat_wire() {
        let mut writer = chat_writer(&[]);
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
