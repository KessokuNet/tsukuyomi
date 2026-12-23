//! OpenAI's `/v1`, end to end: a real socket, the routes, the hub, a streamed turn, the store.
//!
//! The model is scripted and offline: its first call asks for the `note` tool, and its second
//! answers [`ANSWER`] in pieces, paced so that a stream visibly carries them one at a time.
//! What this pins:
//!
//! * both wires stream the model's own fragments, in order, and what they add up to is the
//!   settled answer — the same text a request that did not stream is answered with;
//! * the SSE framing each wire's clients parse: `chat.completion.chunk`s and `[DONE]`, the
//!   Responses API's named, numbered events, and a keepalive comment while a turn is quiet;
//! * a request maps to a conversation under `openai:`, and a later request finds it again;
//! * one turn per conversation (409 and `Retry-After`), and the endpoint's token.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use rig_core::completion::CompletionRequest;
use serde_json::{Value, json};
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi::platforms::a2a::{card, router_with};
use tsukuyomi::wire::Wire;
use tsukuyomi_core::model::has_tool_result;
use tsukuyomi_core::{Delta, FileRunStore, Model, ModelReply, RunStore, Sink};

const TIMEOUT: Duration = Duration::from_secs(20);

/// The offline model, streaming its answer a word at a time with `pace` between words.
struct Paced {
    pace: Duration,
}

#[async_trait]
impl Model for Paced {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        OfflineModel.complete(request).await
    }

    async fn stream(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
    ) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            let words: Vec<&str> = ANSWER.split_inclusive(' ').collect();
            for word in words {
                tokio::time::sleep(self.pace).await;
                deltas(Delta::Text(word.to_string()));
            }
            return self.complete(request).await;
        }
        let reply = self.complete(request).await?;
        for delta in Delta::whole(&reply.content) {
            deltas(delta);
        }
        Ok(reply)
    }
}

struct Served {
    base: String,
    store: Arc<FileRunStore>,
    _scratch: tempfile::TempDir,
}

/// A model that calls the client's `lookup` while it is offered, and answers
/// once its result is in the history — structured, on a resumed run, or
/// embedded in the replay text on a stateless one: the client-tool round
/// trip, offline.
struct Probes;

#[async_trait]
impl Model for Probes {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let history = serde_json::to_string(&request.chat_history).unwrap_or_default();
        if has_tool_result(&request) || history.contains("[tool result for call_probe]") {
            return Ok(ModelReply::text(ANSWER));
        }
        ModelReply::tool_call("call_probe", "client__lookup", json!({ "q": "x" }))
    }
}

/// A model whose first call holds its reply until the test lets it go:
/// dropping the streamed response while it is held is what a harness's
/// stop button does, and every boundary after the reply is the drop's
/// to beat. Later calls answer at once.
struct Gated {
    calls: Arc<AtomicUsize>,
    release: Arc<Notify>,
}

#[async_trait]
impl Model for Gated {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if has_tool_result(&request) || call > 1 {
            return Ok(ModelReply::text(ANSWER));
        }
        ModelReply::tool_call("call-1", "note", json!({ "text": "held" }))
    }

    async fn stream(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
    ) -> tsukuyomi_core::Result<ModelReply> {
        let reply = self.complete(request).await?;
        if self.calls.load(Ordering::SeqCst) == 1 {
            self.release.notified().await;
        }
        for delta in Delta::whole(&reply.content) {
            deltas(delta);
        }
        Ok(reply)
    }
}

/// Calls the client's `ghost` tool, and answers only once a call it made
/// is recorded failed in its history: the client was handed the call, its
/// session has no such tool, and no result ever came back — the replay
/// must say so, or the model calls into the void again.
struct Ghost;

#[async_trait]
impl Model for Ghost {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let history = serde_json::to_string(&request.chat_history).unwrap_or_default();
        if history.contains("not executed by the client") {
            return Ok(ModelReply::text(ANSWER));
        }
        ModelReply::tool_call("call_ghost", "client__ghost", json!({}))
    }
}

/// Answers only if the orphaned result reached its prompt as history.
struct SeesOrphan;

#[async_trait]
impl Model for SeesOrphan {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let history = serde_json::to_string(&request.chat_history).unwrap_or_default();
        if history.contains("42") {
            Ok(ModelReply::text(ANSWER))
        } else {
            Ok(ModelReply::text("lost it"))
        }
    }
}

async fn serve(token: Option<&str>, pace: Duration, keepalive: Duration) -> Served {
    serve_with(Arc::new(Paced { pace }), token, keepalive).await
}

async fn serve_with(model: Arc<dyn Model>, token: Option<&str>, keepalive: Duration) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let agent = Agent::new(
        model,
        Arc::new(NoteToolHost::new(scratch.path().join("tools.log"))),
        store.clone(),
        RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue");
    let hub = Arc::new(Hub::new(agent));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let base = format!("http://{}", socket.local_addr().expect("its address"));
    let routes = router_with(
        Arc::new(Wire::open(hub, "a2a")),
        card(&base, token.is_some()),
        token.map(str::to_string),
        keepalive,
    );
    tokio::spawn(async move { axum::serve(socket, routes).await });
    Served {
        base,
        store,
        _scratch: scratch,
    }
}

async fn quick() -> Served {
    serve(None, Duration::from_millis(1), Duration::from_secs(15)).await
}

async fn post(
    served: &Served,
    path: &str,
    token: Option<&str>,
    headers: &[(&str, &str)],
    body: Value,
) -> reqwest::Response {
    let mut post = reqwest::Client::new()
        .post(format!("{}{path}", served.base))
        .json(&body);
    if let Some(token) = token {
        post = post.bearer_auth(token);
    }
    for (name, value) in headers {
        post = post.header(*name, *value);
    }
    tokio::time::timeout(TIMEOUT, post.send())
        .await
        .expect("the endpoint should answer")
        .expect("the request should reach it")
}

async fn read(response: reqwest::Response) -> String {
    tokio::time::timeout(TIMEOUT, response.text())
        .await
        .expect("the stream should end")
        .expect("a body")
}

/// An SSE body as its frames: each one's `event:` name, its `data:`, and whether it was a
/// comment.
#[derive(Debug)]
struct Frame {
    event: Option<String>,
    data: Option<String>,
    comment: bool,
}

fn frames(body: &str) -> Vec<Frame> {
    body.split("\n\n")
        .filter(|block| !block.trim().is_empty())
        .map(|block| {
            let mut frame = Frame {
                event: None,
                data: None,
                comment: false,
            };
            for line in block.lines() {
                if let Some(event) = line.strip_prefix("event:") {
                    frame.event = Some(event.trim().to_string());
                } else if let Some(data) = line.strip_prefix("data:") {
                    frame.data = Some(data.trim_start().to_string());
                } else if line.starts_with(':') {
                    frame.comment = true;
                }
            }
            frame
        })
        .collect()
}

fn chat_body(stream: bool) -> Value {
    json!({
        "model": "tsukuyomi",
        "stream": stream,
        "stream_options": { "include_usage": true },
        "messages": [
            { "role": "system", "content": "be brief" },
            { "role": "user", "content": "write one note" },
        ],
    })
}

/// The one client tool both wires are offered: `lookup`.
fn lookup_tools(chat: bool) -> Value {
    if chat {
        json!([{ "type": "function",
                 "function": { "name": "lookup", "description": "look it up",
                               "parameters": { "type": "object", "properties": {} } } }])
    } else {
        json!([{ "type": "function", "name": "lookup", "description": "look it up",
                 "parameters": { "type": "object", "properties": {} } }])
    }
}

#[tokio::test]
async fn models_lists_the_agent() {
    let served = quick().await;
    let listed: Value = reqwest::get(format!("{}/v1/models", served.base))
        .await
        .expect("an answer")
        .json()
        .await
        .expect("json");
    assert_eq!(listed["object"], "list");
    assert_eq!(listed["data"][0]["id"], "tsukuyomi");
    assert_eq!(listed["data"][0]["object"], "model");

    let unknown = post(
        &served,
        "/v1/chat/completions",
        None,
        &[],
        json!({ "model": "gpt-4o", "messages": [{ "role": "user", "content": "hi" }] }),
    )
    .await;
    assert_eq!(unknown.status(), reqwest::StatusCode::NOT_FOUND);
    let error: Value = unknown.json().await.expect("an OpenAI error body");
    assert_eq!(error["error"]["code"], "model_not_found");
}

#[tokio::test]
async fn a_chat_completion_answers_with_the_turn_statelessly() {
    let served = quick().await;
    let answered: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &[("x-tsukuyomi-conversation", "c1")],
        chat_body(false),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(answered["object"], "chat.completion");
    assert_eq!(answered["choices"][0]["message"]["role"], "assistant");
    assert_eq!(answered["choices"][0]["message"]["content"], ANSWER);
    assert_eq!(answered["choices"][0]["finish_reason"], "stop");
    assert!(answered["usage"]["total_tokens"].as_u64().unwrap() > 0);

    // Stateless: the header names nothing kept — no conversation stands
    // under the client's key. Continuity is the replay the client sends.
    let kept = served.store.load("openai:c1").await.expect("the store");
    assert!(kept.messages.is_empty(), "no conversation kept under the client's key");
    let answered: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &[],
        json!({ "model": "tsukuyomi", "messages": [
            { "role": "user", "content": "write one note" },
            { "role": "assistant", "content": ANSWER },
            { "role": "user", "content": "and again" },
        ] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(answered["choices"][0]["message"]["content"], ANSWER);
}

#[tokio::test]
async fn a_streamed_chat_completion_is_the_models_pieces_then_done() {
    let served = quick().await;
    let response = post(&served, "/v1/chat/completions", None, &[], chat_body(true)).await;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert!(
        response.headers()[reqwest::header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let frames = frames(&read(response).await);
    let data: Vec<&str> = frames.iter().filter_map(|f| f.data.as_deref()).collect();
    assert_eq!(data.last(), Some(&"[DONE]"), "{data:?}");

    let chunks: Vec<Value> = data[..data.len() - 1]
        .iter()
        .map(|data| serde_json::from_str(data).expect("a JSON chunk"))
        .collect();
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk["object"] == "chat.completion.chunk")
    );
    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");

    let pieces: Vec<&str> = chunks
        .iter()
        .filter_map(|chunk| chunk["choices"][0]["delta"]["content"].as_str())
        .filter(|piece| !piece.is_empty())
        .collect();
    assert_eq!(
        pieces.len(),
        ANSWER.split(' ').count(),
        "one chunk a word: {pieces:?}"
    );
    assert_eq!(pieces.concat(), ANSWER, "the pieces add up to the answer");

    let finish = chunks
        .iter()
        .position(|chunk| chunk["choices"][0]["finish_reason"] == "stop")
        .expect("a finishing chunk");
    let usage = chunks.last().expect("the usage chunk");
    assert!(finish < chunks.len() - 1);
    assert_eq!(usage["choices"], json!([]));
    assert!(usage["usage"]["completion_tokens"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn a_quiet_stream_says_it_is_alive() {
    let served = serve(None, Duration::from_millis(150), Duration::from_millis(30)).await;
    let body = read(post(&served, "/v1/chat/completions", None, &[], chat_body(true)).await).await;
    let frames = frames(&body);
    assert!(
        frames.iter().any(|f| f.comment),
        "a keepalive comment: {body}"
    );
    let pieces: String = frames
        .iter()
        .filter_map(|f| f.data.as_deref())
        .filter(|data| *data != "[DONE]")
        .filter_map(|data| {
            let chunk = serde_json::from_str::<Value>(data).ok()?;
            chunk["choices"][0]["delta"]["content"]
                .as_str()
                .map(str::to_string)
        })
        .collect();
    assert_eq!(pieces, ANSWER, "a comment is not content");
}

#[tokio::test]
async fn a_response_answers_with_its_items_and_a_later_one_continues_it() {
    let served = quick().await;
    let first: Value = post(
        &served,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "input": "write one note", "instructions": "be brief" }),
    )
    .await
    .json()
    .await
    .expect("a response");
    assert_eq!(first["object"], "response");
    assert_eq!(first["status"], "completed");
    let output = first["output"].as_array().expect("output items");
    // The agent's own call is not the client's to run, so it is not an output
    // item: a client runs every function_call it is shown.
    assert!(
        output.iter().all(|item| item["type"] != "function_call"),
        "no call of the agent's own: {output:?}"
    );
    let message = output.last().expect("an item");
    assert_eq!(message["type"], "message");
    assert_eq!(message["content"][0]["text"], ANSWER);

    let second: Value = post(
        &served,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "input": "again", "previous_response_id": first["id"] }),
    )
    .await
    .json()
    .await
    .expect("a response");
    assert_eq!(second["previous_response_id"], first["id"]);
    assert_eq!(second["status"], "completed");

    // Stateless: an unknown previous response is not resolved anywhere —
    // the replay in `input` is the context, so the turn simply answers.
    let unknown: Value = post(
        &served,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "input": "x", "previous_response_id": "resp_nope" }),
    )
    .await
    .json()
    .await
    .expect("a response");
    assert_eq!(unknown["status"], "completed");
    assert_eq!(unknown["previous_response_id"], "resp_nope");
}

#[tokio::test]
async fn a_streamed_response_is_named_numbered_events_that_add_up_to_the_answer() {
    let served = quick().await;
    let body = read(
        post(
            &served,
            "/v1/responses",
            None,
            &[],
            json!({ "model": "tsukuyomi", "input": "write one note", "stream": true,
                    "conversation": "r1" }),
        )
        .await,
    )
    .await;
    let events: Vec<(String, Value)> = frames(&body)
        .into_iter()
        .filter(|f| !f.comment)
        .map(|f| {
            let data: Value =
                serde_json::from_str(f.data.as_deref().expect("data")).expect("a JSON event");
            let name = f.event.expect("an event: line");
            assert_eq!(data["type"], name.as_str(), "the name is the type");
            (name, data)
        })
        .collect();
    let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names[..2], ["response.created", "response.in_progress"]);
    assert_eq!(names.last(), Some(&"response.completed"));
    assert!(!names.contains(&"[DONE]"));
    for (index, (_, data)) in events.iter().enumerate() {
        assert_eq!(data["sequence_number"], json!(index), "numbered in order");
    }
    // The agent's own call is not the client's to run, so the stream has no
    // function-call events for it: a client would execute what it saw.
    assert!(
        !names
            .iter()
            .any(|name| name.starts_with("response.function_call_arguments")),
        "no call of the agent's own: {names:?}"
    );

    let text: String = events
        .iter()
        .filter(|(name, _)| name == "response.output_text.delta")
        .map(|(_, data)| data["delta"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(text, ANSWER);
    let completed = &events.last().unwrap().1["response"];
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["conversation"]["id"], "r1");
    assert_eq!(
        completed["output"].as_array().unwrap().last().unwrap()["content"][0]["text"],
        ANSWER
    );
}

#[tokio::test]
async fn a_chat_client_tool_round_trips_by_call_id() {
    let served = serve_with(Arc::new(Probes), None, Duration::from_secs(15)).await;
    let headers = [("x-tsukuyomi-conversation", "probe")];
    let first: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &headers,
        json!({ "model": "tsukuyomi", "tools": lookup_tools(true),
                "messages": [{ "role": "user", "content": "look it up" }] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    let choice = &first["choices"][0];
    assert_eq!(choice["finish_reason"], "tool_calls");
    let call = &choice["message"]["tool_calls"][0];
    assert_eq!(call["id"], "call_probe", "the id the client answers by");
    assert_eq!(call["function"]["name"], "lookup", "the client's own name");

    let second: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &headers,
        json!({ "model": "tsukuyomi", "tools": lookup_tools(true), "messages": [
            { "role": "user", "content": "look it up" },
            { "role": "assistant", "content": null, "tool_calls": [call] },
            { "role": "tool", "tool_call_id": "call_probe", "content": "42" },
        ] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(second["choices"][0]["message"]["content"], ANSWER);
    assert_eq!(second["choices"][0]["finish_reason"], "stop");
}

/// Regression (a client tool its session cannot run): the call is handed
/// over, the client never answers it, and the next replay records it as a
/// failed tool result — the model retries from an explicit failure
/// instead of the call vanishing into a placeholder.
#[tokio::test]
async fn an_unanswered_client_call_rides_back_as_a_failure() {
    let served = serve_with(Arc::new(Ghost), None, Duration::from_secs(15)).await;
    let ghost_tools = json!([{
        "type": "function",
        "function": { "name": "ghost", "parameters": { "type": "object" } },
    }]);
    let first: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &[],
        json!({ "model": "tsukuyomi", "tools": ghost_tools, "messages": [
            { "role": "user", "content": "look it up" }] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    let choice = &first["choices"][0];
    assert_eq!(choice["finish_reason"], "tool_calls");
    let call = &choice["message"]["tool_calls"][0];
    assert_eq!(call["id"], "call_ghost");
    assert_eq!(call["function"]["name"], "ghost");

    // The client sends the next turn without ever answering the call: its
    // session has no such tool, so there was nothing to answer with.
    let second: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &[],
        json!({ "model": "tsukuyomi", "tools": ghost_tools, "messages": [
            { "role": "user", "content": "look it up" },
            { "role": "assistant", "content": null, "tool_calls": [call] },
            { "role": "user", "content": "again" },
        ] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(second["choices"][0]["message"]["content"], ANSWER);
    assert_eq!(second["choices"][0]["finish_reason"], "stop");
}

#[tokio::test]
async fn a_response_client_tool_round_trips_by_call_id() {
    let served = serve_with(Arc::new(Probes), None, Duration::from_secs(15)).await;
    let first: Value = post(
        &served,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "input": "look it up", "tools": lookup_tools(false) }),
    )
    .await
    .json()
    .await
    .expect("a response");
    let call = first["output"]
        .as_array()
        .expect("output items")
        .iter()
        .find(|item| item["type"] == "function_call")
        .expect("the client's call, shown")
        .clone();
    assert_eq!(call["name"], "lookup");
    let call_id = call["call_id"]
        .as_str()
        .expect("the id the client answers by");
    assert!(!call_id.is_empty(), "never an empty call id: {call}");

    let second: Value = post(
        &served,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "previous_response_id": first["id"],
                "tools": lookup_tools(false),
                "input": [{ "type": "function_call_output", "call_id": call_id,
                            "output": "42" }] }),
    )
    .await
    .json()
    .await
    .expect("a response");
    assert_eq!(second["status"], "completed");
    let message = second["output"]
        .as_array()
        .expect("output items")
        .last()
        .unwrap();
    assert_eq!(message["type"], "message");
    assert_eq!(message["content"][0]["text"], ANSWER);
}

/// Regression (forked Delta convo replaying its history): answers for
/// calls no run in this conversation is waiting on are replayed history,
/// not a failure — the turn answers the new user message instead of
/// dying on the orphans. Pinned on both wires.
#[tokio::test]
async fn orphaned_tool_answers_are_replayed_history_not_a_failure() {
    let served = quick().await;
    // The Responses half runs on a model that answers only if the
    // orphaned result was embedded in its prompt.
    let orphaned = serve_with(Arc::new(SeesOrphan), None, Duration::from_secs(15)).await;

    let answered: Value = post(
        &orphaned,
        "/v1/responses",
        None,
        &[],
        json!({ "model": "tsukuyomi", "conversation": "forked", "input": [
            { "type": "function_call", "call_id": "call_old", "name": "lookup",
              "arguments": "{}" },
            { "type": "function_call_output", "call_id": "call_old", "output": "42" },
            { "role": "user", "content": "thanks, continue" },
        ] }),
    )
    .await
    .json()
    .await
    .expect("a response");
    assert_eq!(answered["status"], "completed");
    let message = answered["output"]
        .as_array()
        .expect("output items")
        .last()
        .unwrap();
    assert_eq!(message["type"], "message");
    assert_eq!(message["content"][0]["text"], ANSWER);

    let answered: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &[("x-tsukuyomi-conversation", "forked-chat")],
        json!({ "model": "tsukuyomi", "messages": [
            { "role": "user", "content": "look it up" },
            { "role": "assistant", "content": null, "tool_calls": [
                { "id": "call_old", "type": "function",
                  "function": { "name": "lookup", "arguments": "{}" } }] },
            { "role": "tool", "tool_call_id": "call_old", "content": "42" },
            { "role": "user", "content": "thanks, continue" },
        ] }),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(answered["choices"][0]["message"]["content"], ANSWER);
    assert_eq!(answered["choices"][0]["finish_reason"], "stop");
}

#[tokio::test]
async fn a_second_request_for_a_conversation_in_a_turn_is_refused_with_retry_after() {
    // One turn per conversation binds the durable opt-in: a created
    // (`conv_…`) conversation's key, claimed while its turn runs.
    // Stateless requests each mint their own conversation and never
    // collide.
    let served = serve(None, Duration::from_millis(300), Duration::from_secs(15)).await;
    let body = |conversation: &str| {
        json!({ "model": "tsukuyomi", "input": "write one note", "stream": true,
                "conversation": conversation })
    };
    let running = post(&served, "/v1/responses", None, &[], body("conv_busy")).await;
    assert_eq!(running.status(), reqwest::StatusCode::OK);

    let refused = post(&served, "/v1/responses", None, &[], body("conv_busy")).await;
    assert_eq!(refused.status(), reqwest::StatusCode::CONFLICT);
    assert!(refused.headers().contains_key(reqwest::header::RETRY_AFTER));

    // Another conversation is not held up.
    let other = post(&served, "/v1/responses", None, &[], body("conv_free")).await;
    assert_eq!(other.status(), reqwest::StatusCode::OK);
    read(running).await;
    read(other).await;
}

#[tokio::test]
async fn with_a_token_v1_refuses_a_caller_without_it() {
    let served = serve(
        Some("t0ken"),
        Duration::from_millis(1),
        Duration::from_secs(15),
    )
    .await;
    let models = reqwest::get(format!("{}/v1/models", served.base))
        .await
        .expect("an answer");
    assert_eq!(models.status(), reqwest::StatusCode::UNAUTHORIZED);
    let refused = post(&served, "/v1/chat/completions", None, &[], chat_body(false)).await;
    assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
    let wrong = post(&served, "/v1/responses", Some("guess"), &[], json!({})).await;
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);

    let answered: Value = post(
        &served,
        "/v1/chat/completions",
        Some("t0ken"),
        &[],
        chat_body(false),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(answered["choices"][0]["message"]["content"], ANSWER);
}

/// Regression (harness stop buttons, which only drop the response): the
/// dropped streamed turn stops at its next boundary — the held model
/// call returns into the cancel check before its tool batch, so no
/// second model call happens and the gated `note` never runs.
#[tokio::test]
async fn dropping_a_streamed_response_cancels_its_turn() {
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    // A short keepalive: a tick is what lets the server notice the
    // dropped connection while the model call is still held.
    let served = serve_with(
        Arc::new(Gated {
            calls: Arc::clone(&calls),
            release: Arc::clone(&release),
        }),
        None,
        Duration::from_millis(20),
    )
    .await;
    let headers = [("x-tsukuyomi-conversation", "dropped")];
    let mut response = post(
        &served,
        "/v1/chat/completions",
        None,
        &headers,
        chat_body(true),
    )
    .await;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let first = response
        .chunk()
        .await
        .expect("a chunk")
        .expect("the role chunk");
    assert!(!first.is_empty(), "the stream opened");
    drop(response);
    // Several keepalive ticks for the server to notice the drop and
    // flag the turn, all before the held call is let go.
    tokio::time::sleep(Duration::from_millis(400)).await;
    release.notify_one();

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stored = served
            .store
            .load("openai:dropped")
            .await
            .expect("the store");
        if stored.run.is_none() {
            break;
        }
        assert!(Instant::now() < deadline, "the dropped turn never settled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no model call after the drop");
    assert_eq!(
        NoteToolHost::executions(&served._scratch.path().join("tools.log")).unwrap_or(0),
        0,
        "the held note never ran"
    );

    // And the conversation answers the next request as a fresh turn.
    let answered: Value = post(
        &served,
        "/v1/chat/completions",
        None,
        &headers,
        chat_body(false),
    )
    .await
    .json()
    .await
    .expect("a chat.completion");
    assert_eq!(answered["choices"][0]["message"]["content"], ANSWER);
}
