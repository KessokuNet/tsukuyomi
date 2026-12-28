//! A hand-rolled client for the bot's A2A HTTP wire.
//!
//! The wire is the one `crates/tsukuyomi/src/platforms/a2a.rs` serves: the A2A SDK's
//! JSON-RPC binding at `/`, the agent card at `/.well-known/agent-card.json`, and
//! `/trace` beside both, everything but the card behind the bot's bearer token when
//! `[a2a]` names one. This module speaks that dialect directly — method `SendMessage`
//! with an `A2A-Version: 1.0` header and 1.x message parts, as the SDK's JSON-RPC
//! binding dispatches it — rather than pulling in an A2A client crate or any
//! tsukuyomi crate. Replies are read as raw JSON and their text taken defensively:
//! a direct `Message`, a task's artifacts or status message, and the two stream
//! update shapes, in either the 1.x wrappers (`{message}` / `{task}`) or a bare
//! 0.3-style object.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

/// Where the card is read, beside the wire's other routes.
pub const CARD_PATH: &str = "/.well-known/agent-card.json";

/// How much of a response body an error message carries.
const SNIPPET_CHARS: usize = 300;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// What a send was answered with: the text its parts carry, and the task it became
/// when it became one. `state` is the peer's own word for a task's state (`completed`,
/// `TASK_STATE_FAILED`, …), kept as spoken.
#[derive(Debug, Clone, Default)]
pub struct Answer {
    pub text: String,
    pub task_id: Option<String>,
    pub state: Option<String>,
}

impl Answer {
    /// Whether the state word names a failure, in any spelling a peer uses.
    pub fn failed(&self) -> bool {
        self.state.as_deref().is_some_and(|state| {
            let upper = state.trim().to_uppercase();
            upper.contains("FAILED")
                || upper.contains("REJECTED")
                || upper.contains("CANCELED")
                || upper.contains("CANCELLED")
        })
    }
}

/// A client for one bot endpoint: its base URL and bearer token, when the bot's
/// `[a2a]` section names one. The token is kept out of `Debug` output, as the
/// listener's is on the server side.
pub struct Client {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self {
            base: self.base.clone(),
            token: self.token.clone(),
            http: self.http.clone(),
        }
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base)
            .field("token", &self.token.as_ref().map(|_| "[redacted]"))
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client for `base` (`http://host:port`, a trailing slash forgiven), carrying
    /// `token` as a bearer token when one is configured.
    pub fn new(base: &str, token: Option<String>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .build()
            .map_err(|error| format!("the HTTP client cannot be built: {error}"))?;
        Ok(Self {
            base: base.trim_end_matches('/').to_string(),
            token,
            http,
        })
    }

    /// The base URL requests are built from.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// The agent card as raw JSON text, exactly as served.
    ///
    /// The card is the one route the bearer check does not cover, so no token is
    /// sent here even when one is configured.
    pub async fn card_text(&self) -> Result<String, String> {
        let url = format!("{}{CARD_PATH}", self.base);
        let response = self
            .http
            .get(&url)
            .header("accept", "application/json")
            .send()
            .await
            .map_err(|error| describe(&url, &error))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| describe(&url, &error))?;
        if !status.is_success() {
            return Err(format!(
                "the agent card at {url} answered HTTP {status}{}",
                snippet(&body)
            ));
        }
        Ok(body)
    }

    /// Hand `text` to the bot in `context_id` and read its answer.
    ///
    /// One `SendMessage` JSON-RPC call to `/`: a text part in a caller-named
    /// context, which the bot answers under its `a2a:` namespace. A fresh
    /// `messageId` is minted per send, so a retry is a new message rather than
    /// the resent answer the wire dedupes on.
    pub async fn send(&self, context_id: &str, text: &str) -> Result<Answer, String> {
        self.post_message(send_request(
            context_id,
            text,
            &next_message_id(),
            &next_id(),
        ))
        .await
    }

    /// Steer the running task `task_id` with `text`: one `SendMessage` whose
    /// message carries the `taskId` and no `contextId` — the task's own
    /// conversation is the destination. The bot answers with the task
    /// itself, working; nothing here waits for its end, which the caller
    /// follows by asking again or watching `trace`.
    pub async fn steer(&self, task_id: &str, text: &str) -> Result<Answer, String> {
        self.post_message(steer_request(task_id, text, &next_message_id(), &next_id()))
            .await
    }

    /// One `SendMessage` call to `/`, answered: the HTTP block `send` and
    /// `steer` share — headers, the bearer token, the status and envelope
    /// refusals, and the answer read out of the result.
    async fn post_message(&self, payload: Value) -> Result<Answer, String> {
        let url = format!("{}/", self.base);
        let mut request = self
            .http
            .post(&url)
            .header("accept", "application/json")
            .header("A2A-Version", "1.0")
            .json(&payload);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| describe(&url, &error))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| describe(&url, &error))?;
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(format!(
                "the bot refused this caller (HTTP {status}): set its bearer token with --token or TSK_TOKEN{} (the card is public; everything else is not)",
                snippet(&body)
            ));
        }
        if !status.is_success() {
            return Err(format!(
                "the bot answered HTTP {status} to SendMessage{}",
                snippet(&body)
            ));
        }
        let envelope: Value = serde_json::from_str(&body).map_err(|_| {
            format!(
                "the bot answered SendMessage with no JSON{}",
                snippet(&body)
            )
        })?;
        if let Some(error) = rpc_error(&envelope) {
            return Err(format!("SendMessage failed: {error}"));
        }
        let result = envelope
            .get("result")
            .ok_or_else(|| "the bot's answer has no result".to_string())?;
        answer_from_result(result)
    }

    /// Begin the `/trace` SSE stream: replay from `after` (an RFC3339
    /// instant, or the endpoint's recent-history default when none is
    /// given), in batches of `limit` (the endpoint caps it), then the
    /// live tail, which keeps paging forward through any backlog.
    ///
    /// The status is known before any frame arrives — a refused caller or a
    /// bot with no trace source wired answers here, not mid-stream — so the
    /// caller checks it and then reads the body as it comes.
    pub async fn trace_response(
        &self,
        after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<reqwest::Response, String> {
        let mut query = Vec::new();
        if let Some(after) = after {
            query.push(format!("after={}", percent_encode(after)));
        }
        if let Some(limit) = limit {
            query.push(format!("limit={limit}"));
        }
        let url = if query.is_empty() {
            format!("{}/trace", self.base)
        } else {
            format!("{}/trace?{}", self.base, query.join("&"))
        };
        let mut request = self.http.get(&url).header("accept", "text/event-stream");
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| describe(&url, &error))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response.text().await.unwrap_or_default();
        if status.as_u16() == 401 || status.as_u16() == 403 {
            Err(format!(
                "the bot refused this caller (HTTP {status}): set its bearer token with --token or TSK_TOKEN{} (a trace says what the bot did, so it is behind the same token)",
                snippet(&body)
            ))
        } else if status.as_u16() == 404 {
            Err(format!(
                "the bot has no /trace at {url} (HTTP {status}){}: traces are served only when the bot wired a trace source into its [a2a] listener",
                snippet(&body)
            ))
        } else {
            Err(format!(
                "the bot answered HTTP {status} to /trace{}",
                snippet(&body)
            ))
        }
    }

    /// Begin a streaming send (`SendStreamingMessage`): the turn as SSE,
    /// framed as task + artifact + status updates. The caller reads the
    /// body as it arrives and parses each SSE frame's data as JSON.
    pub async fn streaming_response(
        &self,
        context_id: &str,
        text: &str,
    ) -> Result<reqwest::Response, String> {
        let url = format!("{}/", self.base);
        let payload = send_streaming_request(context_id, text, &next_message_id(), &next_id());
        let mut request = self
            .http
            .post(&url)
            .header("accept", "text/event-stream")
            .header("A2A-Version", "1.0")
            .json(&payload);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|error| describe(&url, &error))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response.text().await.unwrap_or_default();
        if status.as_u16() == 401 || status.as_u16() == 403 {
            Err(format!(
                "the bot refused this caller (HTTP {status}): set its bearer token with --token or TSK_TOKEN{}",
                snippet(&body)
            ))
        } else {
            Err(format!(
                "the bot answered HTTP {status} to SendStreamingMessage{}",
                snippet(&body)
            ))
        }
    }
}

/// A streaming send, as JSON: `SendStreamingMessage` in the caller's context.
fn send_streaming_request(context_id: &str, text: &str, message_id: &str, id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "SendStreamingMessage",
        "params": {
            "message": {
                "messageId": message_id,
                "contextId": context_id,
                "role": "ROLE_USER",
                "parts": [{ "text": text }],
            },
        },
    })
}

/// A JSON-RPC envelope's `error` as one line: its message, and its code when it
/// has one. `None` when the envelope carries no error object.
pub fn rpc_error(envelope: &Value) -> Option<String> {
    let error = envelope.get("error")?.as_object()?;
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
        .unwrap_or("an error with no message");
    match error.get("code") {
        Some(code) => Some(format!("{message} (code {code})")),
        None => Some(message.to_string()),
    }
}

/// One RPC `result` as an [`Answer`], in whichever wrapper the bot used: a
/// `{message}` / `{task}` pair (1.x), or the bare object (0.3), plus the two
/// stream-update shapes a peer may answer a send with. The text is the
/// message's text parts, or a task's artifacts' text joined by a blank line,
/// or — a task with no artifacts — its status message's text.
pub fn answer_from_result(result: &Value) -> Result<Answer, String> {
    let fail = "the bot's answer is neither a message nor a task";
    if !result.is_object() {
        return Err(fail.to_string());
    }
    let task = result
        .get("task")
        .filter(|task| task.is_object())
        .or_else(|| {
            (result.get("kind").and_then(Value::as_str) == Some("task")
                || (result.get("id").is_some()
                    && result.get("status").is_some_and(Value::is_object)))
            .then_some(result)
        });
    if let Some(task) = task {
        let status = task
            .get("status")
            .filter(|status| status.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let artifacts: Vec<String> = task
            .get("artifacts")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|artifact| {
                        let text = artifact.get("parts").map(artifact_text).unwrap_or_default();
                        (!text.is_empty()).then_some(text)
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
            artifacts.join("\n\n")
        };
        return Ok(Answer {
            text,
            task_id: string_of(task, "id").map(str::to_string),
            state: string_of(&status, "state").map(str::to_string),
        });
    }
    let message = result
        .get("message")
        .filter(|message| message.is_object())
        .or_else(|| {
            (result.get("kind").and_then(Value::as_str) == Some("message")).then_some(result)
        });
    if let Some(message) = message {
        return Ok(Answer {
            text: message.get("parts").map(parts_text).unwrap_or_default(),
            task_id: None,
            state: None,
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
            task_id: string_of(update, "taskId").map(str::to_string),
            state: string_of(&status, "state").map(str::to_string),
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
            task_id: string_of(update, "taskId").map(str::to_string),
            state: Some("working".to_string()),
        });
    }
    Err(fail.to_string())
}

/// A message's parts as text: their text parts, one per line.
fn parts_text(parts: &Value) -> String {
    parts
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|part| string_of(part, "text"))
                .filter(|text| !text.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

/// An artifact's parts as one text: its text parts, and a structured-data part
/// as compact JSON, so an artifact handed over as data arrives as the data.
fn artifact_text(parts: &Value) -> String {
    parts
        .as_array()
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

/// Percent-encode a query value: unreserved bytes and `:` pass, the rest
/// (a `+` in an RFC3339 offset would otherwise decode to a space) escape.
fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b':' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn string_of<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

/// A response body cut for an error line: whitespace folded, one line, bounded.
fn snippet(body: &str) -> String {
    let folded: String = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if folded.is_empty() {
        return String::new();
    }
    let kept: String = folded.chars().take(SNIPPET_CHARS).collect();
    let more = if folded.chars().count() > SNIPPET_CHARS {
        "…"
    } else {
        ""
    };
    format!(" ({kept}{more})")
}

/// A transport failure as the reason it could not be delivered, with the URL
/// it was headed for: what a person needs is which bot and why, not reqwest's
/// own line about the socket.
fn describe(url: &str, error: &reqwest::Error) -> String {
    if error.is_timeout() {
        format!("no answer from {url} within the request timeout")
    } else if error.is_connect() {
        format!("cannot reach {url}: {error}")
    } else {
        format!("{url}: {error}")
    }
}

/// The one call this client makes, as JSON: `SendMessage` in the caller's
/// context, one text part, nothing else — the shape the SDK binding on the
/// bot dispatches (its `a2a::SendMessageRequest` serializes to exactly this).
fn send_request(context_id: &str, text: &str, message_id: &str, id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "SendMessage",
        "params": {
            "message": {
                "messageId": message_id,
                "contextId": context_id,
                "role": "ROLE_USER",
                "parts": [{ "text": text }],
            },
        },
    })
}

/// A steering send, as JSON: `SendMessage` carrying a `taskId` and no
/// `contextId` — the shape the bot's wire steers a running task by (its
/// `a2a::SendMessageRequest` with a task-named message serializes to
/// exactly this).
fn steer_request(task_id: &str, text: &str, message_id: &str, id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "SendMessage",
        "params": {
            "message": {
                "messageId": message_id,
                "taskId": task_id,
                "role": "ROLE_USER",
                "parts": [{ "text": text }],
            },
        },
    })
}

/// A JSON-RPC id no two calls in this process share.
fn next_id() -> String {
    format!("tsk-{}", COUNTER.fetch_add(1, Ordering::SeqCst))
}

/// A message id: time-ordered, so a log of sent messages sorts the way they
/// were sent, and unique across processes by pid and counter.
fn next_message_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    format!(
        "tsk-{}-{nanos:020}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fixtures shaped like the real wire: what the SDK's types serialize to
    // (`a2a::Message` / `a2a::Task` under `SendMessageResponse`'s `{message}` /
    // `{task}` wrappers), plus the bare 0.3 spellings a peer may answer with.

    #[test]
    fn a_direct_message_result_reads_its_text_parts() {
        let result = json!({
            "message": {
                "messageId": "m-agent",
                "role": "ROLE_AGENT",
                "contextId": "room",
                "parts": [{ "text": "hello" }, { "text": "there" }],
            }
        });
        let answer = answer_from_result(&result).expect("a message answer");
        assert_eq!(answer.text, "hello\nthere");
        assert!(answer.task_id.is_none() && answer.state.is_none());

        // The bare 0.3 spelling is the same answer.
        let bare = json!({
            "kind": "message",
            "role": "agent",
            "messageId": "m2",
            "contextId": "room",
            "parts": [{ "kind": "text", "text": "hi" }],
        });
        assert_eq!(
            answer_from_result(&bare).expect("a bare message").text,
            "hi"
        );
    }

    #[test]
    fn a_task_result_reads_its_artifact_text() {
        let result = json!({
            "task": {
                "id": "child-1",
                "contextId": "room",
                "status": {
                    "state": "TASK_STATE_COMPLETED",
                    "message": {
                        "messageId": "m-status",
                        "role": "ROLE_AGENT",
                        "parts": [{ "text": "status words" }],
                    },
                },
                "artifacts": [
                    { "artifactId": "a1", "parts": [{ "text": "the answer" }] },
                ],
            }
        });
        let answer = answer_from_result(&result).expect("a task answer");
        assert_eq!(
            answer.text, "the answer",
            "the artifact, not the status message"
        );
        assert_eq!(answer.task_id.as_deref(), Some("child-1"));
        assert_eq!(answer.state.as_deref(), Some("TASK_STATE_COMPLETED"));
        assert!(answer.task_id.is_some() && !answer.failed());

        // A task with no artifacts falls back to its status message.
        let bare = json!({
            "id": "child-2",
            "contextId": "room",
            "status": {
                "state": "completed",
                "message": { "role": "agent", "parts": [{ "text": "status words" }] },
            },
        });
        let answer = answer_from_result(&bare).expect("a bare task");
        assert_eq!(answer.text, "status words");
        assert_eq!(answer.task_id.as_deref(), Some("child-2"));

        // And a failed task names its failure in either spelling.
        let failed = json!({
            "task": { "id": "child-3", "contextId": "r", "status": { "state": "TASK_STATE_FAILED" } }
        });
        assert!(answer_from_result(&failed).expect("a failed task").failed());
    }

    #[test]
    fn an_error_envelope_reads_its_reason_and_code() {
        let envelope = json!({
            "jsonrpc": "2.0",
            "id": "tsk-1",
            "error": { "code": -32000, "message": "the turn failed" },
        });
        assert_eq!(
            rpc_error(&envelope).as_deref(),
            Some("the turn failed (code -32000)")
        );
        assert_eq!(rpc_error(&json!({ "result": {} })), None);
        // A result that is neither shape is an error, never empty text.
        assert!(answer_from_result(&json!({ "wat": true })).is_err());
    }

    #[test]
    fn the_steer_request_carries_a_task_id_and_no_context() {
        let sent = steer_request("child:1", "stop digging, head north", "m1", "r1");
        assert_eq!(sent["method"], json!("SendMessage"));
        assert_eq!(sent["params"]["message"]["role"], json!("ROLE_USER"));
        assert_eq!(sent["params"]["message"]["taskId"], json!("child:1"));
        assert!(
            sent["params"]["message"].get("contextId").is_none(),
            "a steer names its task, never a context: {sent}"
        );
        assert_eq!(
            sent["params"]["message"]["parts"],
            json!([{ "text": "stop digging, head north" }])
        );
    }

    #[test]
    fn the_send_request_is_the_wire_shape() {
        let sent = send_request("room", "hello", "m1", "r1");
        assert_eq!(sent["method"], json!("SendMessage"));
        assert_eq!(sent["params"]["message"]["role"], json!("ROLE_USER"));
        assert_eq!(sent["params"]["message"]["contextId"], json!("room"));
        assert_eq!(sent["params"]["message"]["messageId"], json!("m1"));
        assert_eq!(
            sent["params"]["message"]["parts"],
            json!([{ "text": "hello" }])
        );
    }
}
