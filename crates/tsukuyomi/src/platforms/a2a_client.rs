//! Calling another agent: the outbound half of A2A.
//!
//! Pots' `src/a2a/client.ts`, re-cut in this crate's shapes: a peer is a URL named in
//! `[a2a.peers.<name>]` ([`crate::config::Config::a2a_peers`]), its card is fetched from
//! `/.well-known/agent-card.json` (then `/.well-known/agent.json` on a 0.3 peer) and cached
//! for five minutes, and JSON-RPC goes to the interface the card names — `message/send`,
//! or `SendMessage` with an `A2A-Version: 1.0` header where the card says protocol 1.x.
//! Results are read as raw JSON, never as this crate's wire types, so a 0.3 peer (bare
//! `kind`-tagged tasks and messages) and a 1.x peer (`{task}` / `{message}` wrappers) are
//! the same answer here, exactly as pots reads them.
//!
//! Pots does not stream to a peer (`message/stream` is never used by its client), so this
//! does not either: a send that comes back as a still-working task is polled with
//! `tasks/get` until it settles or the wait bound runs out. Every request carries the
//! peer's own timeout (30 s unless `[a2a.peers.<name>] timeout` says otherwise), so no
//! call here can hang a turn; a timeout, an HTTP refusal and a JSON-RPC error all surface
//! as one error carrying the peer's name and reason.
//!
//! The model reaches this through the [`A2aTools`] `a2a` tool — pots gives its model the
//! same reach indirectly, as a `task` on the `a2a:<peer>` backend; here a task lists only
//! local work, so the remote send is its own tool beside `task`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use tsukuyomi_core::{Error as CoreError, Result as CoreResult, ToolDef, ToolHost};

/// Where the card is read: a 1.x peer's path first, then a 0.3 peer's.
const CARD_PATHS: [&str; 2] = [
    "/.well-known/agent-card.json",
    "/.well-known/agent.json",
];
/// How long a fetched card is trusted, as pots' client trusts it.
const CARD_CACHE: Duration = Duration::from_secs(5 * 60);
/// How often a working task is looked at again while waiting.
const DEFAULT_POLL: Duration = Duration::from_secs(1);
/// How long a tool's send or wait blocks before saying the task is still working.
const DEFAULT_WAIT: Duration = Duration::from_secs(120);
/// The longest a tool's send or wait may block, however it is asked: thirty minutes,
/// pots' own backend bound for one peer message.
const MAX_WAIT: Duration = Duration::from_secs(30 * 60);
/// How much of a peer's answer body an error message carries.
const SNIPPET_CHARS: usize = 200;

/// One remote agent this bot may call, as `[a2a.peers.<name>]` resolved it.
///
/// The token is a value already read from the place the configuration named (an
/// environment variable or a file) — this struct is past that seam, so it is kept out of
/// its `Debug` output the way the listener's token is.
#[derive(Clone)]
pub struct Peer {
    /// The name the model calls it by, and errors name.
    pub name: String,
    /// Where its card is read; the card says where its JSON-RPC answers.
    pub url: String,
    /// The bearer token it demands, when one is named.
    pub token: Option<String>,
    /// How long one request to it may take before it is a timeout.
    pub timeout: Duration,
}

impl fmt::Debug for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Peer")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("token", &self.token.as_ref().map(|_| "[redacted]"))
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// What a peer's card says, reduced to what a caller needs: where to send, which dialect
/// it speaks, and whether it streams (recorded, as pots records it; not used).
#[derive(Debug, Clone)]
pub struct Card {
    pub name: Option<String>,
    pub version: Option<String>,
    /// The protocol version the card or its JSON-RPC interface names, `1.0` or `0.3.0`.
    pub protocol_version: String,
    /// The JSON-RPC interface's URL.
    pub rpc_url: String,
    /// The interface's tenant, when it names one: spec requires it echoed
    /// as the `tenant` field of every request to that interface.
    pub tenant: Option<String>,
    pub streaming: bool,
    /// Its skills' ids (a skill with no id is named by its name).
    pub skills: Vec<String>,
}

impl Card {
    /// Whether the peer speaks the 1.x dialect (`SendMessage`, `ROLE_USER` parts).
    fn v1(&self) -> bool {
        major_of(&self.protocol_version) >= 1
    }
}

/// A task's state, normalized the way pots normalizes it: a 0.3 `working`, a 1.x
/// `TASK_STATE_WORKING` and a bare `completed` are one vocabulary here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    Working,
    Completed,
    Failed,
    Canceled,
    Rejected,
    InputRequired,
    AuthRequired,
    Unknown,
}

impl TaskState {
    /// Whether the poll is over: the task ended, or it waits on a caller this bot is not.
    pub fn settled(&self) -> bool {
        !matches!(self, TaskState::Working | TaskState::Unknown)
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            TaskState::Working => "working",
            TaskState::Completed => "completed",
            TaskState::Failed => "failed",
            TaskState::Canceled => "canceled",
            TaskState::Rejected => "rejected",
            TaskState::InputRequired => "input_required",
            TaskState::AuthRequired => "auth_required",
            TaskState::Unknown => "unknown",
        };
        f.write_str(name)
    }
}

/// One of a task's artifacts, as the peer named it: its text, and what it is called.
#[derive(Debug, Clone)]
pub struct Artifact {
    pub id: Option<String>,
    pub name: Option<String>,
    pub text: String,
}

/// What a peer answered a send (or a get) with: a bare message, or a task with the text
/// its artifacts (or its status message) carry. `raw` is not kept: the fields here are
/// the whole of what a caller is owed.
#[derive(Debug, Clone)]
pub struct Answer {
    pub text: String,
    /// The task's id, when the answer is one; `None` for a message.
    pub task_id: Option<String>,
    /// The conversation the answer belongs to, when the peer names one.
    pub context_id: Option<String>,
    /// The task's state; `None` for a message.
    pub state: Option<TaskState>,
    pub artifacts: Vec<Artifact>,
}

impl Answer {
    /// Whether this answer is a task (rather than a bare message).
    pub fn is_task(&self) -> bool {
        self.task_id.is_some() || self.state.is_some()
    }

    /// Whether a task answer has settled (see [`TaskState::settled`]); a message has.
    pub fn settled(&self) -> bool {
        self.state.is_none_or(|state| state.settled())
    }
}

/// Why a peer could not be called, or what it answered with an error. The message names
/// the peer and carries the peer's own reason where it gave one; a tool surfaces it
/// verbatim, so the model reads why rather than a guess.
#[derive(Debug)]
pub struct Error(pub String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

/// A failure with the peer's name in front of it, as every error here is shaped.
fn failed(peer: &str, what: impl fmt::Display) -> Error {
    Error(format!("a2a {peer}: {what}"))
}

/// What one send carries besides its text: the conversation and task to continue, and
/// the message id a peer dedupes on when the caller names one (a fresh one is minted
/// otherwise, so a retry is a new message, as pots' is).
#[derive(Debug, Default)]
pub struct Outgoing<'a> {
    pub context_id: Option<&'a str>,
    pub task_id: Option<&'a str>,
    pub message_id: Option<&'a str>,
}

/// A client for one peer: its card cached, every request under its timeout.
///
/// Cheap to build and hold for the process's life — the bot builds one per configured
/// peer at start and keeps them in [`A2aTools`].
pub struct A2aClient {
    peer: Peer,
    http: reqwest::Client,
    poll: Duration,
    card: Mutex<Option<(Instant, Card)>>,
}

impl A2aClient {
    /// A client for `peer`, every request bounded by `peer.timeout`.
    pub fn new(peer: Peer) -> Self {
        let http = reqwest::Client::builder()
            .timeout(peer.timeout)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self::with_http(peer, http, DEFAULT_POLL)
    }

    /// The same over a caller's HTTP client and poll interval (a test's peer answers
    /// faster than a second, and says so by asking).
    pub fn with_http(peer: Peer, http: reqwest::Client, poll: Duration) -> Self {
        Self {
            peer,
            http,
            poll,
            card: Mutex::new(None),
        }
    }

    /// The peer this client calls.
    pub fn peer(&self) -> &Peer {
        &self.peer
    }

    /// The peer's card, fetched once and cached for [`CARD_CACHE`]; a fetch failure is
    /// the peer's reason, never a stale card silently kept past its welcome.
    pub async fn card(&self) -> Result<Card, Error> {
        {
            let held = self.card.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((at, card)) = &*held
                && at.elapsed() < CARD_CACHE
            {
                return Ok(card.clone());
            }
        }
        let card = self.discover().await?;
        *self.card.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), card.clone()));
        Ok(card)
    }

    /// Hand `text` to the peer and read its answer: a message, or a task in whatever
    /// state the peer left it (poll it with [`Self::wait`] for the rest).
    pub async fn send(&self, text: &str, outgoing: Outgoing<'_>) -> Result<Answer, Error> {
        let card = self.card().await?;
        let message_id = outgoing
            .message_id
            .map(str::to_string)
            .unwrap_or_else(|| crate::id().to_string());
        let message = if card.v1() {
            let mut message = json!({
                "role": "ROLE_USER",
                "parts": [{ "text": text, "mediaType": "text/plain" }],
                "messageId": message_id,
            });
            if let Some(context_id) = outgoing.context_id {
                message["contextId"] = json!(context_id);
            }
            if let Some(task_id) = outgoing.task_id {
                message["taskId"] = json!(task_id);
            }
            message
        } else {
            let mut message = json!({
                "kind": "message",
                "role": "user",
                "parts": [{ "kind": "text", "text": text }],
                "messageId": message_id,
            });
            if let Some(context_id) = outgoing.context_id {
                message["contextId"] = json!(context_id);
            }
            if let Some(task_id) = outgoing.task_id {
                message["taskId"] = json!(task_id);
            }
            message
        };
        let method = if card.v1() { "SendMessage" } else { "message/send" };
        let result = self.rpc(&card, method, json!({ "message": message })).await?;
        parse_result(&self.peer.name, method, &result)
    }

    /// One task as it stands now.
    pub async fn get(&self, task_id: &str) -> Result<Answer, Error> {
        let card = self.card().await?;
        let method = if card.v1() { "GetTask" } else { "tasks/get" };
        let result = self.rpc(&card, method, json!({ "id": task_id })).await?;
        parse_result(&self.peer.name, method, &result)
    }

    /// Ask the peer to end one of its tasks.
    pub async fn cancel(&self, task_id: &str) -> Result<Answer, Error> {
        let card = self.card().await?;
        let method = if card.v1() { "CancelTask" } else { "tasks/cancel" };
        let result = self.rpc(&card, method, json!({ "id": task_id })).await?;
        parse_result(&self.peer.name, method, &result)
    }

    /// Poll [`Self::get`] until the task settles or `bound` runs out, answering with the
    /// last shape seen either way — settled or not, the caller reads the state off the
    /// answer rather than out of an error. A get that itself fails ends the wait with
    /// that failure: waiting never outlives the peer's own timeouts by more than one poll.
    pub async fn wait(&self, task_id: &str, bound: Duration) -> Result<Answer, Error> {
        let deadline = Instant::now() + bound;
        loop {
            let answer = self.get(task_id).await?;
            if answer.settled() || Instant::now() >= deadline {
                return Ok(answer);
            }
            let left = deadline - Instant::now();
            tokio::time::sleep(self.poll.min(left)).await;
        }
    }

    /// Send, then wait for a task answer to settle within `bound`: the one call a caller
    /// that wants an answer (rather than a task to hold) makes. A message answer, a
    /// settled task, or a task still working at the bound comes back; the state says
    /// which, and the task id is on the answer for a later [`Self::wait`].
    pub async fn ask(
        &self,
        text: &str,
        outgoing: Outgoing<'_>,
        bound: Duration,
    ) -> Result<Answer, Error> {
        let answer = self.send(text, outgoing).await?;
        if answer.is_task() && !answer.settled() && answer.task_id.is_some() {
            let task_id = answer.task_id.clone().unwrap_or_default();
            return self.wait(&task_id, bound).await;
        }
        Ok(answer)
    }

    /// The card at either of its paths, with the peer's token where one is named.
    async fn discover(&self) -> Result<Card, Error> {
        let base = self.peer.url.trim_end_matches('/');
        let mut problem = "no card there".to_string();
        for path in CARD_PATHS {
            let url = format!("{base}{path}");
            let mut request = self.http.get(&url).header("accept", "application/json");
            if let Some(token) = &self.peer.token {
                request = request.bearer_auth(token);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    problem = format!("{path}: {}", self.describe(&error));
                    continue;
                }
            };
            if !response.status().is_success() {
                problem = format!("{path}: HTTP {}", response.status());
                continue;
            }
            let body = match response.text().await {
                Ok(body) => body,
                Err(error) => {
                    problem = format!("{path}: {}", self.describe(&error));
                    continue;
                }
            };
            let parsed: Value = match serde_json::from_str::<Value>(&body) {
                Ok(parsed) if parsed.is_object() => parsed,
                _ => {
                    problem = format!("{path}: not a JSON object");
                    continue;
                }
            };
            return card_of(&parsed).map_err(|why| {
                failed(&self.peer.name, format!("{path}: {why}"))
            });
        }
        Err(failed(
            &self.peer.name,
            format!("no agent card at {base} ({problem})"),
        ))
    }

    /// One JSON-RPC call, answered with its `result` or the peer's reason for refusing.
    async fn rpc(&self, card: &Card, method: &str, params: Value) -> Result<Value, Error> {
        let mut params = params;
        if let Some(tenant) = &card.tenant
            && let Some(object) = params.as_object_mut()
        {
            object.insert("tenant".to_string(), json!(tenant));
        }
        let mut request = self
            .http
            .post(&card.rpc_url)
            .header("accept", "application/json")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": crate::id().to_string(),
                "method": method,
                "params": params,
            }));
        if let Some(token) = &self.peer.token {
            request = request.bearer_auth(token);
        }
        if card.v1() {
            request = request.header("A2A-Version", "1.0");
        }
        let fail = |what: String| failed(&self.peer.name, format!("{method} failed: {what}"));
        let response = request
            .send()
            .await
            .map_err(|error| fail(self.describe(&error)))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| fail(self.describe(&error)))?;
        if !status.is_success() {
            if status.as_u16() == 401 || status.as_u16() == 403 {
                return Err(fail(format!(
                    "the peer refused this bot's token (HTTP {status}){}",
                    snippet(&body)
                )));
            }
            return Err(fail(format!("HTTP {status}{}", snippet(&body))));
        }
        let parsed: Value = serde_json::from_str(&body)
            .map_err(|_| fail(format!("answered with no JSON{}", snippet(&body))))?;
        if !parsed.is_object() {
            return Err(fail("its answer is not a JSON object".to_string()));
        }
        if let Some(error) = parsed.get("error").filter(|error| error.is_object()) {
            let code = error
                .get("code")
                .map(|code| format!(" (code {code})"))
                .unwrap_or_default();
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .filter(|message| !message.is_empty())
                .unwrap_or("an error with no message");
            return Err(fail(format!("{message}{code}")));
        }
        parsed
            .get("result")
            .cloned()
            .ok_or_else(|| fail("its answer has no result".to_string()))
    }

    /// A transport failure as the peer's timeout or its own words, never a bare reqwest
    /// line: the timeout is the bound the caller configured, so it is named in it.
    fn describe(&self, error: &reqwest::Error) -> String {
        if error.is_timeout() {
            format!("no answer within {} ms", self.peer.timeout.as_millis())
        } else {
            error.to_string()
        }
    }
}

/// A card's JSON as a [`Card`]: its JSON-RPC interface where the card lists one, else its
/// top-level `url` (a 0.3 peer's shape), and its protocol version from either.
fn card_of(json: &Value) -> Result<Card, String> {
    let interfaces: Vec<&Value> = json
        .get("supportedInterfaces")
        .and_then(Value::as_array)
        .map(|rows| rows.iter().collect())
        .unwrap_or_default();
    let rpc = interfaces.iter().find(|one| {
        one.get("url").is_some_and(Value::is_string)
            && one
                .get("protocolBinding")
                .and_then(Value::as_str)
                .is_some_and(|binding| binding.eq_ignore_ascii_case("JSONRPC"))
    });
    let rpc_url = rpc
        .and_then(|one| one.get("url"))
        .and_then(Value::as_str)
        .filter(|url| !url.is_empty())
        .or_else(|| json.get("url").and_then(Value::as_str).filter(|url| !url.is_empty()))
        .ok_or_else(|| "its card names no JSONRPC interface".to_string())?
        .to_string();
    let protocol_version = rpc
        .and_then(|one| one.get("protocolVersion"))
        .and_then(Value::as_str)
        .or_else(|| json.get("protocolVersion").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| if rpc.is_some() { "1.0".to_string() } else { "0.3.0".to_string() });
    let tenant = rpc
        .and_then(|one| one.get("tenant"))
        .and_then(Value::as_str)
        .filter(|tenant| !tenant.is_empty())
        .map(str::to_string);
    let streaming = json
        .get("capabilities")
        .and_then(|caps| caps.get("streaming"))
        .and_then(Value::as_bool)
        == Some(true);
    let skills = json
        .get("skills")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|skill| {
                    skill
                        .get("id")
                        .and_then(Value::as_str)
                        .or_else(|| skill.get("name").and_then(Value::as_str))
                        .filter(|id| !id.is_empty())
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Card {
        name: string_of(json, "name").map(str::to_string),
        version: string_of(json, "version").map(str::to_string),
        protocol_version,
        rpc_url,
        tenant,
        streaming,
        skills,
    })
}

/// One RPC `result` as an [`Answer`], in whichever wrapper the peer used — pots'
/// `parseResult`, field for field: `{task}` or a bare task, `{message}` or a bare
/// message, and the two stream-update shapes a peer may answer a send with.
fn parse_result(peer: &str, method: &str, result: &Value) -> Result<Answer, Error> {
    let fail = |what: &str| failed(peer, format!("{method} failed: {what}"));
    if !result.is_object() {
        return Err(fail("its result is not an object"));
    }
    let task = result.get("task").filter(|task| task.is_object()).or_else(|| {
        (result.get("kind").and_then(Value::as_str) == Some("task")
            || (result.get("id").is_some() && result.get("status").is_some_and(Value::is_object)))
        .then_some(result)
    });
    if let Some(task) = task {
        let id = task
            .get("id")
            .and_then(|id| match id {
                Value::String(id) if !id.is_empty() => Some(id.clone()),
                Value::Number(id) => Some(id.to_string()),
                _ => None,
            })
            .ok_or_else(|| fail("its task has no id"))?;
        let status = task
            .get("status")
            .filter(|status| status.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let artifacts: Vec<Artifact> = task
            .get("artifacts")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter(|artifact| artifact.is_object())
                    .filter_map(|artifact| {
                        let text = parts_content(artifact.get("parts"));
                        (!text.is_empty()).then(|| Artifact {
                            id: string_of(artifact, "artifactId").map(str::to_string),
                            name: string_of(artifact, "name").map(str::to_string),
                            text,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let status_text = status
            .get("message")
            .and_then(|message| message.get("parts"))
            .map(parts_text)
            .unwrap_or_default();
        let text = if artifacts.is_empty() {
            status_text
        } else {
            artifacts
                .iter()
                .map(|artifact| artifact.text.clone())
                .collect::<Vec<_>>()
                .join("\n")
        };
        return Ok(Answer {
            text,
            task_id: Some(id),
            context_id: string_of(task, "contextId").map(str::to_string),
            state: Some(state_of(status.get("state"))),
            artifacts,
        });
    }
    let message = result
        .get("message")
        .filter(|message| message.is_object())
        .or_else(|| (result.get("kind").and_then(Value::as_str) == Some("message")).then_some(result));
    if let Some(message) = message {
        return Ok(Answer {
            text: message.get("parts").map(parts_text).unwrap_or_default(),
            task_id: None,
            context_id: string_of(message, "contextId").map(str::to_string),
            state: None,
            artifacts: Vec::new(),
        });
    }
    let status_update = result
        .get("statusUpdate")
        .filter(|update| update.is_object())
        .or_else(|| {
            (result.get("kind").and_then(Value::as_str) == Some("status-update")).then_some(result)
        });
    if let Some(update) = status_update {
        let status = update
            .get("status")
            .filter(|status| status.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        return Ok(Answer {
            text: status
                .get("message")
                .and_then(|message| message.get("parts"))
                .map(parts_text)
                .unwrap_or_default(),
            task_id: string_of(update, "taskId").map(str::to_string).filter(|id| !id.is_empty()),
            context_id: string_of(update, "contextId").map(str::to_string),
            state: Some(state_of(status.get("state"))),
            artifacts: Vec::new(),
        });
    }
    let artifact_update = result
        .get("artifactUpdate")
        .filter(|update| update.is_object())
        .or_else(|| {
            (result.get("kind").and_then(Value::as_str) == Some("artifact-update"))
                .then_some(result)
        });
    if let Some(update) = artifact_update {
        return Ok(Answer {
            text: update
                .get("artifact")
                .and_then(|artifact| artifact.get("parts"))
                .map(parts_text)
                .unwrap_or_default(),
            task_id: string_of(update, "taskId").map(str::to_string).filter(|id| !id.is_empty()),
            context_id: string_of(update, "contextId").map(str::to_string),
            state: Some(TaskState::Working),
            artifacts: Vec::new(),
        });
    }
    Err(fail("its result is neither a task nor a message"))
}

/// A task state in any peer's spelling, normalized: `TASK_STATE_INPUT_REQUIRED`,
/// `input-required` and `completed` are one word here.
fn state_of(value: Option<&Value>) -> TaskState {
    let Some(raw) = value.and_then(Value::as_str) else {
        return TaskState::Unknown;
    };
    let upper = raw.trim().to_uppercase();
    let bare = upper.strip_prefix("TASK_STATE_").unwrap_or(&upper);
    let name: String = bare
        .chars()
        .map(|c| if c == '-' || c == ' ' { '_' } else { c })
        .collect();
    match name.as_str() {
        "SUBMITTED" | "WORKING" => TaskState::Working,
        "COMPLETED" => TaskState::Completed,
        "FAILED" => TaskState::Failed,
        "CANCELED" | "CANCELLED" => TaskState::Canceled,
        "REJECTED" => TaskState::Rejected,
        "INPUT_REQUIRED" => TaskState::InputRequired,
        "AUTH_REQUIRED" => TaskState::AuthRequired,
        _ => TaskState::Unknown,
    }
}

/// A message's parts as text: their text parts, one per line.
fn parts_text(parts: &Value) -> String {
    parts
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|part| string_of(part, "text"))
                .filter(|text| !text.is_empty())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

/// An artifact's parts as one text: its text parts, and a structured-data part as
/// compact JSON, so an artifact handed over as data arrives as the data.
fn parts_content(parts: Option<&Value>) -> String {
    parts
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|part| {
                    string_of(part, "text")
                        .filter(|text| !text.is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            part.get("data")
                                .filter(|data| data.is_object())
                                .map(|data| data.to_string())
                        })
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

fn string_of<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

fn major_of(version: &str) -> u32 {
    let digits: String = version.trim().chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().unwrap_or(0)
}

fn snippet(body: &str) -> String {
    let cut: String = body.trim().chars().take(SNIPPET_CHARS).collect();
    if cut.is_empty() {
        String::new()
    } else {
        format!(": {cut}")
    }
}

/// The peers a bot calls, and the tool that calls them, beside every tool `inner` serves.
///
/// With no peers configured the tool does not exist: a bot that names no peer advertises
/// no `a2a` (the same reason the HTTP wire is off until `[a2a]` listens).
pub struct A2aTools {
    clients: BTreeMap<String, A2aClient>,
    inner: Arc<dyn ToolHost>,
}

impl A2aTools {
    /// The `a2a` tool over `peers`, beside `inner`'s tools.
    pub fn new(peers: Vec<Peer>, inner: Arc<dyn ToolHost>) -> Self {
        Self {
            clients: peers
                .into_iter()
                .map(|peer| (peer.name.clone(), A2aClient::new(peer)))
                .collect(),
            inner,
        }
    }

    /// The same over clients a caller built (a test's, with its poll and timeouts).
    pub fn with_clients(clients: Vec<A2aClient>, inner: Arc<dyn ToolHost>) -> Self {
        Self {
            clients: clients
                .into_iter()
                .map(|client| (client.peer.name.clone(), client))
                .collect(),
            inner,
        }
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["a2a"];

    /// The `a2a` tool, as the model sees it.
    fn definition(&self) -> ToolDef {
        let peers: Vec<&str> = self.clients.keys().map(String::as_str).collect();
        ToolDef::new(
            "a2a",
            format!(
                "Call another agent over A2A, a peer named in this bot's configuration ({}). \
                 action send: hand `text` to `peer` and wait for its answer (contextId \
                 continues a conversation there; messageId is the id a peer dedupes on; \
                 timeout is how many seconds to wait, at most 1800). A task that is still \
                 working when the wait ends says so, with its task id. \
                 action card: what `peer`'s card says — its name, version, protocol and skills. \
                 action get: a peer task's state and answer so far (task: its id). \
                 action wait: wait until a peer task settles or timeout runs out. \
                 action cancel: ask the peer to end a task. \
                 Answers come back as the peer's text; a task that failed, was canceled or now \
                 waits for a person is an error carrying the peer's reason.",
                peers.join(", ")
            ),
            json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["send", "card", "get", "wait", "cancel"] },
                    "peer": { "type": "string" },
                    "text": { "type": "string" },
                    "contextId": { "type": "string" },
                    "messageId": { "type": "string" },
                    "task": { "type": "string" },
                    "timeout": { "type": "number" }
                },
                "required": ["action"]
            }),
        )
    }

    /// The client for `peer` — its configured name, or (as pots names a backend)
    /// `a2a:<name>`.
    fn client(&self, peer: &str) -> CoreResult<&A2aClient> {
        let name = peer.strip_prefix("a2a:").unwrap_or(peer);
        self.clients.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.clients.keys().map(String::as_str).collect();
            CoreError::Tool(format!(
                "no peer `{peer}`; the peers are: {}",
                known.join(", ")
            ))
        })
    }
}

/// The argument `key`, which must be a string naming a peer or a task.
fn named<'a>(arguments: &'a Value, key: &str) -> CoreResult<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| CoreError::Tool(format!("this tool needs `{key}`, a string")))
}

/// The seconds a send or wait may block: the argument's, the default's, capped.
fn wait_bound(arguments: &Value) -> CoreResult<Duration> {
    match arguments.get("timeout").and_then(Value::as_f64) {
        None => Ok(DEFAULT_WAIT),
        Some(seconds) if seconds > MAX_WAIT.as_secs() as f64 => Ok(MAX_WAIT),
        Some(seconds) if seconds > 0.0 => Ok(Duration::from_secs_f64(seconds)),
        Some(_) => Err(CoreError::Tool(
            "`timeout` is how long to wait, in seconds; it must be longer than zero".into(),
        )),
    }
}

/// One peer answer as the tool returns it: the peer's text under a one-line head naming
/// the task and state it came from. A task that ended without an answer, or waits for a
/// person a bot cannot be, is a tool error carrying the peer's reason — the model's next
/// move is to read why, not to quote an empty answer as one.
fn render(peer: &str, answer: &Answer, waited: Duration) -> CoreResult<Value> {
    let text = if answer.text.is_empty() { "(no text)" } else { &answer.text };
    match answer.state {
        None => Ok(Value::String(format!("{peer} answered:\n{text}"))),
        Some(TaskState::Completed) => Ok(Value::String(format!(
            "{} answered (task {}):\n{text}",
            peer,
            answer.task_id.as_deref().unwrap_or("?")
        ))),
        Some(state) if !state.settled() => Ok(Value::String(format!(
            "{peer} task {} is still {state} after {}s; ask again with action wait (task: {})",
            answer.task_id.as_deref().unwrap_or("?"),
            waited.as_secs(),
            answer.task_id.as_deref().unwrap_or("?")
        ))),
        Some(state) => Err(CoreError::Tool(format!(
            "a2a {peer}: task {} {state}: {}",
            answer.task_id.as_deref().unwrap_or("?"),
            if answer.text.is_empty() {
                "the peer gave no reason".to_string()
            } else {
                answer.text.clone()
            }
        ))),
    }
}

#[async_trait]
impl ToolHost for A2aTools {
    async fn definitions(&self) -> CoreResult<Vec<ToolDef>> {
        let mut tools = self.inner.definitions().await?;
        tools.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        if !self.clients.is_empty() {
            tools.push(self.definition());
        }
        Ok(tools)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> CoreResult<Value> {
        if name != "a2a" || self.clients.is_empty() {
            return self.inner.execute(name, arguments).await;
        }
        let failed = |error: Error| CoreError::Tool(error.to_string());
        match arguments.get("action").and_then(Value::as_str) {
            Some("send") => {
                let client = self.client(named(arguments, "peer")?)?;
                let text = arguments
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                    .ok_or_else(|| CoreError::Tool("this tool needs `text`, a string".into()))?;
                let bound = wait_bound(arguments)?;
                let outgoing = Outgoing {
                    context_id: arguments.get("contextId").and_then(Value::as_str),
                    task_id: arguments.get("task").and_then(Value::as_str),
                    message_id: arguments.get("messageId").and_then(Value::as_str),
                };
                let answer = client.ask(text, outgoing, bound).await.map_err(failed)?;
                render(&client.peer.name, &answer, bound)
            }
            Some("card") => {
                let client = self.client(named(arguments, "peer")?)?;
                let card = client.card().await.map_err(failed)?;
                let mut lines = vec![format!(
                    "{}: protocol {}, JSON-RPC at {}, streaming: {}",
                    card.name.as_deref().unwrap_or(&client.peer.name),
                    card.protocol_version,
                    card.rpc_url,
                    card.streaming
                )];
                if let Some(version) = &card.version {
                    lines.push(format!("version {version}"));
                }
                if !card.skills.is_empty() {
                    lines.push(format!("skills: {}", card.skills.join(", ")));
                }
                Ok(Value::String(lines.join("\n")))
            }
            Some("get") => {
                let client = self.client(named(arguments, "peer")?)?;
                let answer = client.get(named(arguments, "task")?).await.map_err(failed)?;
                render(&client.peer.name, &answer, Duration::ZERO)
            }
            Some("wait") => {
                let client = self.client(named(arguments, "peer")?)?;
                let bound = wait_bound(arguments)?;
                let answer = client
                    .wait(named(arguments, "task")?, bound)
                    .await
                    .map_err(failed)?;
                render(&client.peer.name, &answer, bound)
            }
            Some("cancel") => {
                let client = self.client(named(arguments, "peer")?)?;
                let answer = client.cancel(named(arguments, "task")?).await.map_err(failed)?;
                render(&client.peer.name, &answer, Duration::ZERO)
            }
            Some(other) => Err(CoreError::Tool(format!(
                "`a2a` actions are send, card, get, wait and cancel, not `{other}`"
            ))),
            None => Err(CoreError::Tool("`a2a` takes an `action`".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use serde_json::json;

    /// How a fake peer behaves, switched per test by its text or its method.
    #[derive(Clone, Copy, PartialEq)]
    enum Mode {
        /// `SendMessage` answers a bare message; `GetTask` a completed task.
        Message,
        /// `SendMessage` answers a working task; `GetTask` then completes it.
        Task,
        /// `GetTask` answers a failed task carrying the peer's reason as its status text.
        FailedTask,
        /// Every RPC answers a JSON-RPC error.
        RpcError,
        /// Every RPC sleeps past any test client's timeout, then answers.
        Slow,
    }

    /// What a fake peer saw: the last RPC's method and headers, and how often it was asked.
    #[derive(Default)]
    struct Seen {
        methods: Vec<String>,
        authorization: Option<String>,
        version: Option<String>,
        sends: usize,
    }

    struct Fake {
        base: String,
        seen: Arc<Mutex<Seen>>,
    }

    /// A fake A2A peer on a loopback socket: a card naming this socket's JSON-RPC
    /// interface, and one RPC route whose answer `mode` chooses. With `token`, every
    /// route but the card demands it, as [`super::super::a2a`]'s bearer does.
    async fn fake(mode: Mode, token: Option<&str>) -> Fake {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let base = format!("http://{}", socket.local_addr().expect("its address"));
        let seen = Arc::new(Mutex::new(Seen::default()));
        let card = json!({
            "name": "fake peer",
            "version": "9.9",
            "protocolVersion": "1.0",
            "supportedInterfaces": [{
                "url": base.clone(),
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0"
            }],
            "capabilities": { "streaming": true },
            "skills": [{ "id": "converse" }, { "name": "code" }]
        });
        let state = Arc::new(FakeState {
            mode,
            token: token.map(str::to_string),
            seen: Arc::clone(&seen),
            card,
        });
        let app = Router::new()
            .route("/.well-known/agent-card.json", get(card_route))
            .route("/", axum::routing::post(rpc))
            .with_state(state);
        tokio::spawn(async move {
            let _ = axum::serve(socket, app).await;
        });
        Fake { base, seen }
    }

    struct FakeState {
        mode: Mode,
        token: Option<String>,
        seen: Arc<Mutex<Seen>>,
        card: Value,
    }

    /// The card is public, with or without the token, as the real endpoint serves it.
    async fn card_route(
        axum::extract::State(state): axum::extract::State<Arc<FakeState>>,
    ) -> axum::Json<Value> {
        axum::Json(state.card.clone())
    }

    fn refused(state: &FakeState, headers: &HeaderMap) -> bool {
        match &state.token {
            Some(token) => {
                let expected = format!("Bearer {token}");
                headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    != Some(expected.as_str())
            }
            None => false,
        }
    }

    async fn rpc(
        axum::extract::State(state): axum::extract::State<Arc<FakeState>>,
        headers: HeaderMap,
        axum::Json(body): axum::Json<Value>,
    ) -> (StatusCode, axum::Json<Value>) {
        if refused(&state, &headers) {
            return (StatusCode::UNAUTHORIZED, axum::Json(json!({ "error": "no" })));
        }
        let method = body
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        {
            let mut seen = state.seen.lock().unwrap();
            seen.methods.push(method.clone());
            if method == "SendMessage" || method == "message/send" {
                seen.sends += 1;
            }
            seen.authorization = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            seen.version = headers
                .get("a2a-version")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
        }
        if state.mode == Mode::Slow {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let envelope = |result: Value| (StatusCode::OK, axum::Json(json!({ "jsonrpc": "2.0", "id": 1, "result": result })));
        match (state.mode, method.as_str()) {
            (Mode::RpcError, _) => (
                StatusCode::OK,
                axum::Json(json!({
                    "jsonrpc": "2.0", "id": 1,
                    "error": { "code": -32042, "message": "the peer is broken" }
                })),
            ),
            (_, "SendMessage" | "message/send") if state.mode == Mode::Task || state.mode == Mode::FailedTask => {
                envelope(json!({ "task": {
                    "id": "t1", "contextId": "ctx-1",
                    "status": { "state": "TASK_STATE_WORKING" }, "artifacts": []
                }}))
            }
            (_, "GetTask" | "tasks/get") if state.mode == Mode::FailedTask => {
                envelope(json!({ "task": {
                    "id": "t1", "contextId": "ctx-1",
                    "status": { "state": "failed", "message": {
                        "parts": [{ "text": "it could not do that" }]
                    }},
                    "artifacts": []
                }}))
            }
            (_, "GetTask" | "tasks/get") => {
                envelope(json!({ "task": {
                    "id": "t1", "contextId": "ctx-1",
                    "status": { "state": "TASK_STATE_COMPLETED" },
                    "artifacts": [{
                        "artifactId": "a1", "name": "result",
                        "parts": [{ "text": "done text", "mediaType": "text/plain" }]
                    }]
                }}))
            }
            (_, "SendMessage" | "message/send") => {
                envelope(json!({ "message": {
                    "messageId": "r1", "role": "ROLE_AGENT", "contextId": "ctx-1",
                    "parts": [{ "text": "pong", "mediaType": "text/plain" }]
                }}))
            }
            (_, "CancelTask" | "tasks/cancel") => {
                envelope(json!({ "task": {
                    "id": "t1", "contextId": "ctx-1",
                    "status": { "state": "TASK_STATE_CANCELED" }, "artifacts": []
                }}))
            }
            _ => (
                StatusCode::OK,
                axum::Json(json!({
                    "jsonrpc": "2.0", "id": 1,
                    "error": { "code": -32601, "message": "unknown method" }
                })),
            ),
        }
    }

    fn peer(base: &str, token: Option<&str>, timeout: Duration) -> Peer {
        Peer {
            name: "fake".to_string(),
            url: format!("{base}/"),
            token: token.map(str::to_string),
            timeout,
        }
    }

    fn client(peer: Peer) -> A2aClient {
        let http = reqwest::Client::builder()
            .timeout(peer.timeout)
            .build()
            .expect("a client");
        A2aClient::with_http(peer, http, Duration::from_millis(10))
    }

    /// Nothing behind the tool: its own definitions stay empty, and every other name
    /// falls through to it.
    struct Nothing;

    #[async_trait]
    impl ToolHost for Nothing {
        async fn definitions(&self) -> CoreResult<Vec<ToolDef>> {
            Ok(vec![ToolDef::new("note", "", json!({}))])
        }
        async fn execute(&self, name: &str, _: &Value) -> CoreResult<Value> {
            Ok(json!(name))
        }
    }

    #[tokio::test]
    async fn the_card_is_fetched_and_a_message_answer_is_mapped() {
        let fake = fake(Mode::Message, Some("t0ken")).await;
        let client = client(peer(&fake.base, Some("t0ken"), Duration::from_secs(5)));

        let card = client.card().await.expect("the card");
        assert_eq!(card.name.as_deref(), Some("fake peer"));
        assert_eq!(card.protocol_version, "1.0");
        assert_eq!(card.rpc_url, fake.base);
        assert!(card.streaming);
        assert_eq!(card.skills, ["converse", "code"]);

        let answer = client
            .send("hello", Outgoing { context_id: Some("ctx-1"), ..Default::default() })
            .await
            .expect("the answer");
        assert!(!answer.is_task());
        assert_eq!(answer.text, "pong");
        assert_eq!(answer.context_id.as_deref(), Some("ctx-1"));

        let seen = fake.seen.lock().unwrap();
        assert_eq!(seen.methods, ["SendMessage"]);
        assert_eq!(seen.authorization.as_deref(), Some("Bearer t0ken"));
        assert_eq!(seen.version.as_deref(), Some("1.0"));
    }

    #[tokio::test]
    async fn a_task_answer_is_polled_and_its_artifact_is_the_text() {
        let fake = fake(Mode::Task, None).await;
        let client = client(peer(&fake.base, None, Duration::from_secs(5)));

        let answer = client
            .ask("do it", Outgoing::default(), Duration::from_secs(5))
            .await
            .expect("the answer");
        assert_eq!(answer.task_id.as_deref(), Some("t1"));
        assert_eq!(answer.state, Some(TaskState::Completed));
        assert_eq!(answer.text, "done text");
        assert_eq!(answer.artifacts.len(), 1);
        assert_eq!(answer.artifacts[0].name.as_deref(), Some("result"));

        let seen = fake.seen.lock().unwrap();
        assert_eq!(seen.methods, ["SendMessage", "GetTask"]);
    }

    #[tokio::test]
    async fn a_failed_task_surfaces_as_a_tool_error_with_the_peers_reason() {
        let fake = fake(Mode::FailedTask, None).await;
        let tools = A2aTools::with_clients(
            vec![client(peer(&fake.base, None, Duration::from_secs(5)))],
            Arc::new(Nothing),
        );
        let error = tools
            .execute("a2a", &json!({ "action": "send", "peer": "fake", "text": "do it" }))
            .await
            .expect_err("a failed task is not an answer");
        let reason = error.to_string();
        assert!(reason.contains("failed"), "{reason}");
        assert!(reason.contains("it could not do that"), "{reason}");
    }

    #[tokio::test]
    async fn the_tool_sends_gets_a_card_and_refuses_an_unknown_peer() {
        let fake = fake(Mode::Message, None).await;
        let tools = A2aTools::with_clients(
            vec![client(peer(&fake.base, None, Duration::from_secs(5)))],
            Arc::new(Nothing),
        );
        let names: Vec<String> = tools
            .definitions()
            .await
            .expect("definitions")
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["note", "a2a"]);

        let sent = tools
            .execute("a2a", &json!({ "action": "send", "peer": "a2a:fake", "text": "hello" }))
            .await
            .expect("the answer");
        assert_eq!(sent, json!("fake answered:\npong"));

        let card = tools
            .execute("a2a", &json!({ "action": "card", "peer": "fake" }))
            .await
            .expect("the card");
        let card_text = card.as_str().expect("the card as text");
        assert!(card_text.contains("fake peer"), "{card_text}");
        assert!(card_text.contains("converse, code"), "{card_text}");

        let unknown = tools
            .execute("a2a", &json!({ "action": "send", "peer": "nope", "text": "x" }))
            .await
            .expect_err("no such peer");
        assert!(unknown.to_string().contains("no peer `nope`"), "{unknown}");

        // Second send reads the cached card: still one underlying send method each time,
        // and no second card fetch is observable from here beyond sends succeeding.
        let again = tools
            .execute("a2a", &json!({ "action": "send", "peer": "fake", "text": "hello" }))
            .await
            .expect("the answer again");
        assert_eq!(again, sent);
        assert_eq!(fake.seen.lock().unwrap().sends, 2);
    }

    #[tokio::test]
    async fn with_no_peers_the_tool_is_not_advertised() {
        let tools = A2aTools::new(vec![], Arc::new(Nothing));
        let names: Vec<String> = tools
            .definitions()
            .await
            .expect("definitions")
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["note"]);
    }

    #[tokio::test]
    async fn a_jsonrpc_error_surfaces_with_the_peers_reason_and_code() {
        let fake = fake(Mode::RpcError, None).await;
        let client = client(peer(&fake.base, None, Duration::from_secs(5)));
        let error = client.send("hello", Outgoing::default()).await.expect_err("the peer refused");
        let reason = error.to_string();
        assert!(reason.contains("a2a fake"), "{reason}");
        assert!(reason.contains("the peer is broken"), "{reason}");
        assert!(reason.contains("-32042"), "{reason}");
    }

    #[tokio::test]
    async fn a_refused_token_surfaces_as_the_peers_refusal() {
        let fake = fake(Mode::Message, Some("t0ken")).await;
        let client = client(peer(&fake.base, Some("wrong"), Duration::from_secs(5)));
        let error = client.send("hello", Outgoing::default()).await.expect_err("refused");
        let reason = error.to_string();
        assert!(reason.contains("401"), "{reason}");
    }

    #[tokio::test]
    async fn a_slow_peer_times_out_at_its_bound_not_the_servers_pace() {
        let fake = fake(Mode::Slow, None).await;
        let client = client(peer(&fake.base, None, Duration::from_millis(150)));
        let started = Instant::now();
        let error = client
            .send("hello", Outgoing::default())
            .await
            .expect_err("the peer is too slow");
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        let reason = error.to_string();
        assert!(reason.contains("no answer within 150 ms"), "{reason}");
    }

    #[test]
    fn a_bare_03_task_and_message_parse_like_a_wrapped_one() {
        let task = parse_result(
            "p",
            "message/send",
            &json!({
                "kind": "task", "id": "t9", "contextId": "c9",
                "status": { "state": "working" }, "artifacts": []
            }),
        )
        .expect("a bare task");
        assert_eq!(task.task_id.as_deref(), Some("t9"));
        assert_eq!(task.state, Some(TaskState::Working));
        assert!(!task.settled());

        let message = parse_result(
            "p",
            "message/send",
            &json!({
                "kind": "message", "role": "agent", "contextId": "c9",
                "parts": [{ "kind": "text", "text": "hi" }]
            }),
        )
        .expect("a bare message");
        assert_eq!(message.text, "hi");
        assert!(message.settled());

        let refused = parse_result("p", "message/send", &json!({ "wat": true }));
        assert!(refused.is_err());
    }

    #[test]
    fn a_peers_token_is_never_in_its_debug_output() {
        let peer = peer("http://127.0.0.1:1", Some("hunter2"), Duration::from_secs(1));
        let shown = format!("{peer:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(shown.contains("[redacted]"), "{shown}");
    }
}
