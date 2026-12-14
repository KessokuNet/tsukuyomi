//! The HTTP wire, end to end: a real socket, the SDK's bindings, the hub, a turn, the store.
//!
//! Every request is built from the SDK's own types and serialized by them, so what this
//! proves is the agent's behaviour behind the wire format, not a hand-copied JSON shape:
//!
//! * a `SendMessage` is answered with a `Message` — never a task — carrying the turn's
//!   answer and the caller's own `contextId`;
//! * the caller's context lives under the wire's namespace in the store (`a2a:room`), so an
//!   HTTP caller cannot name a chat channel's conversation;
//! * a resent `messageId` is answered again without a second turn;
//! * a `SendStreamingMessage` streams the turn as a stream-only task's artifact chunks and
//!   ends with the same answer, as its `completed` status;
//! * the task methods say there is no such task, because a message is not one — and a send or
//!   stream naming a `taskId` on a wire with no tasks wired is not-found (send) or refused
//!   unsupported (stream, steering being send-only), running no turn either way;
//! * with a token, nothing but the card answers a caller that does not present it;
//! * the card, `/wake` and the A2A bindings share one listener, `/wake` answering to the
//!   webhook token and the bindings to the A2A one — neither token opens the other's routes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use std::sync::Mutex;

use a2a::{SendMessageResponse, StreamResponse, TaskState, error_code};
use async_trait::async_trait;
use rig_agent::run::RunSpec;
use serde_json::{Value, json};
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi::platforms::a2a::{card, router_with_wake};
use tsukuyomi::platforms::webhook::WakeSink;
use tsukuyomi::wire::Wire;
use tsukuyomi_core::{FileRunStore, RunStore};

const TIMEOUT: Duration = Duration::from_secs(10);

/// A `SendMessageRequest` from `context`, as a caller on the wire builds it.
fn request(context: &str, from: &str, text: &str) -> a2a::SendMessageRequest {
    let mut message = a2a::Message::new(a2a::Role::User, vec![a2a::Part::text(text)]);
    message.context_id = Some(context.to_string());
    message.metadata = Some(HashMap::from([(
        tsukuyomi::wire::FROM.to_string(),
        from.into(),
    )]));
    a2a::SendMessageRequest {
        message,
        configuration: None,
        metadata: None,
        tenant: None,
    }
}

/// A running HTTP wire over an offline agent, and what the test inspects afterwards.
struct Served {
    base: String,
    store: Arc<FileRunStore>,
    log: std::path::PathBuf,
    _scratch: tempfile::TempDir,
}

async fn serve(token: Option<&str>) -> Served {
    serve_inner(token, None).await
}

async fn serve_inner(
    token: Option<&str>,
    wake: Option<(Arc<dyn WakeSink>, Option<String>)>,
) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");
    let store = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let agent = Agent::new(
        Arc::new(OfflineModel),
        Arc::new(NoteToolHost::new(&log)),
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
    let routes = router_with_wake(
        Arc::new(Wire::open(hub, "a2a")),
        card(&base, token.is_some()),
        token.map(str::to_string),
        wake,
    );
    tokio::spawn(async move { axum::serve(socket, routes).await });
    Served {
        base,
        store,
        log,
        _scratch: scratch,
    }
}

/// One JSON-RPC call, answered with the whole envelope.
async fn call(
    served: &Served,
    token: Option<&str>,
    method: &str,
    params: Value,
) -> reqwest::Response {
    let mut post = reqwest::Client::new()
        .post(&served.base)
        .header("A2A-Version", "1.0")
        .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }));
    if let Some(token) = token {
        post = post.bearer_auth(token);
    }
    tokio::time::timeout(TIMEOUT, post.send())
        .await
        .expect("the wire should answer")
        .expect("the request should reach it")
}

/// A `SendMessage` from `context`, with a chosen `messageId`, answered.
async fn send(served: &Served, context: &str, message_id: &str, text: &str) -> a2a::Message {
    let mut sent = request(context, "ignored on an open wire", text);
    sent.message.message_id = message_id.to_string();
    let envelope: Value = call(
        served,
        None,
        "SendMessage",
        serde_json::to_value(&sent).unwrap(),
    )
    .await
    .json()
    .await
    .expect("a JSON-RPC envelope");
    let result = envelope
        .get("result")
        .unwrap_or_else(|| panic!("an answer, not an error: {envelope}"));
    match serde_json::from_value(result.clone()).expect("a SendMessageResponse") {
        SendMessageResponse::Message(message) => message,
        SendMessageResponse::Task(task) => panic!("a message is not a task, got {}", task.id),
    }
}

#[tokio::test]
async fn a_send_is_one_turn_answered_with_a_message_in_the_callers_context() {
    let served = serve(None).await;

    let answer = send(&served, "room", "m1", "hello").await;
    assert_eq!(answer.text(), Some(ANSWER));
    assert_eq!(answer.context_id.as_deref(), Some("room"));
    assert_eq!(answer.role, a2a::Role::Agent);

    // The caller's `room` is the wire's `a2a:room`: no other wire can name it.
    let conversation = served.store.load("a2a:room").await.expect("the store");
    assert!(!conversation.messages.is_empty(), "the turn was kept");
    assert!(
        served
            .store
            .load("room")
            .await
            .expect("the store")
            .messages
            .is_empty(),
        "nothing outside the namespace was written"
    );

    // The same messageId again is the same answer, and no second turn.
    let again = send(&served, "room", "m1", "hello").await;
    assert_eq!(again.message_id, answer.message_id);
    assert_eq!(NoteToolHost::executions(&served.log).expect("the log"), 1);
}

/// `SendStreamingMessage`: the turn's fragments as artifact chunks of a stream-only task, then
/// the answer — the same `Message` a send gets — as its `completed` status.
#[tokio::test]
async fn a_streamed_send_carries_the_turn_and_ends_with_its_answer() {
    let served = serve(None).await;
    let mut sent = request("room", "ignored on an open wire", "hello");
    sent.message.message_id = "s1".to_string();
    let body = tokio::time::timeout(
        TIMEOUT,
        call(
            &served,
            None,
            "SendStreamingMessage",
            serde_json::to_value(&sent).unwrap(),
        )
        .await
        .text(),
    )
    .await
    .expect("the stream should end")
    .expect("an SSE body");

    let events: Vec<StreamResponse> = body
        .split("\n\n")
        .filter_map(|block| block.lines().find_map(|line| line.strip_prefix("data:")))
        .map(|data| {
            let envelope: Value = serde_json::from_str(data.trim()).expect("a JSON-RPC envelope");
            serde_json::from_value(envelope["result"].clone())
                .unwrap_or_else(|_| panic!("a stream event, not an error: {envelope}"))
        })
        .collect();

    let StreamResponse::Task(task) = &events[0] else {
        panic!("a stream opens with its task: {:?}", events[0]);
    };
    assert_eq!(task.context_id, "room");
    assert_eq!(task.status.state, TaskState::Working);

    // The answer artifact, as a client folds it: a chunk with `append: false` replaces.
    let mut answer = String::new();
    let mut calls = 0;
    for event in &events[1..events.len() - 1] {
        let StreamResponse::ArtifactUpdate(update) = event else {
            panic!("between the task and its end, only artifact chunks: {event:?}");
        };
        assert_eq!(update.task_id, task.id);
        if update.artifact.artifact_id == tsukuyomi::wire::ANSWER {
            if update.append != Some(true) {
                answer.clear();
            }
            for part in &update.artifact.parts {
                if let a2a::PartContent::Text(text) = &part.content {
                    answer.push_str(text);
                }
            }
        } else if update.artifact.name.as_deref() == Some("note") {
            calls += 1;
        }
    }
    assert_eq!(answer, ANSWER, "the artifact folds to the answer");
    assert!(calls > 0, "the call to `note` streamed as it was written");

    let Some(StreamResponse::StatusUpdate(done)) = events.last() else {
        panic!("a stream ends with its status: {:?}", events.last());
    };
    assert_eq!(done.status.state, TaskState::Completed);
    let message = done.status.message.as_ref().expect("the answer");
    assert_eq!(message.text(), Some(ANSWER));

    // The same turn, sent again, is the same answer with no second turn — and no task.
    let again = send(&served, "room", "s1", "hello").await;
    assert_eq!(again.message_id, message.message_id);
    assert_eq!(NoteToolHost::executions(&served.log).expect("the log"), 1);
}

#[tokio::test]
async fn the_task_methods_say_a_message_made_no_task() {
    let served = serve(None).await;
    send(&served, "room", "m1", "hello").await;

    let envelope: Value = call(&served, None, "GetTask", json!({ "id": "anything" }))
        .await
        .json()
        .await
        .expect("a JSON-RPC envelope");
    assert_eq!(
        envelope["error"]["code"],
        json!(error_code::TASK_NOT_FOUND),
        "{envelope}"
    );
}

/// Steering needs a task runner (`with_tasks`): this harness wires none, so a `SendMessage`
/// naming a `taskId` is not-found rather than a turn in the caller's context — and a streamed
/// one is refused unsupported outright, before any turn could run. Neither refusal executes
/// the model host.
#[tokio::test]
async fn a_send_naming_a_task_without_tasks_wired_is_not_found_and_a_stream_is_refused() {
    let served = serve(None).await;

    let mut sent = request("room", "ignored on an open wire", "head north");
    sent.message.message_id = "steer1".to_string();
    sent.message.task_id = Some("child:1".to_string());
    let envelope: Value = call(
        &served,
        None,
        "SendMessage",
        serde_json::to_value(&sent).unwrap(),
    )
    .await
    .json()
    .await
    .expect("a JSON-RPC envelope");
    assert_eq!(
        envelope["error"]["code"],
        json!(error_code::TASK_NOT_FOUND),
        "{envelope}"
    );

    let mut streamed = request("room", "ignored on an open wire", "head north");
    streamed.message.message_id = "steer2".to_string();
    streamed.message.task_id = Some("child:1".to_string());
    let envelope: Value = call(
        &served,
        None,
        "SendStreamingMessage",
        serde_json::to_value(&streamed).unwrap(),
    )
    .await
    .json()
    .await
    .expect("a JSON-RPC envelope");
    assert_eq!(
        envelope["error"]["code"],
        json!(error_code::UNSUPPORTED_OPERATION),
        "{envelope}"
    );
    assert_eq!(
        NoteToolHost::executions(&served.log).expect("the log"),
        0,
        "neither refusal ran a turn"
    );
}

#[tokio::test]
async fn the_card_says_where_and_how_to_call() {
    let served = serve(Some("t0ken")).await;
    let card: a2a::AgentCard = reqwest::get(format!(
        "{}{}",
        served.base,
        a2a_server::WELL_KNOWN_AGENT_CARD_PATH
    ))
    .await
    .expect("the card is public")
    .json()
    .await
    .expect("an agent card");
    assert_eq!(card.name, "tsukuyomi");
    assert_eq!(card.supported_interfaces.len(), 2);
    assert_eq!(card.capabilities.push_notifications, Some(true));
    assert!(card.security_schemes.is_some(), "a token is advertised");
}

/// A wake sink that records what it was asked — the store's stand-in.
#[derive(Default)]
struct RecordingSink {
    calls: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl WakeSink for RecordingSink {
    async fn wake(&self, place: &str, text: &str) -> Result<String, tsukuyomi::platforms::Error> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((place.to_string(), text.to_string()));
        Ok("wake:01TEST".to_string())
    }
}

/// One `POST /wake`, answered with the whole response.
async fn post_wake(served: &Served, token: Option<&str>, body: Value) -> reqwest::Response {
    let mut post = reqwest::Client::new()
        .post(format!("{}/wake", served.base))
        .json(&body);
    if let Some(token) = token {
        post = post.bearer_auth(token);
    }
    tokio::time::timeout(TIMEOUT, post.send())
        .await
        .expect("the wire should answer")
        .expect("the request should reach it")
}

#[tokio::test]
async fn the_card_and_the_wake_share_one_listener_but_not_a_token() {
    let sink = Arc::new(RecordingSink::default());
    let wake: Arc<dyn WakeSink> = sink.clone();
    let served = serve_inner(
        Some("a2a-t0ken"),
        Some((wake, Some("wake-t0ken".to_string()))),
    )
    .await;

    // The card stays public on the shared listener.
    let card: a2a::AgentCard = reqwest::get(format!(
        "{}{}",
        served.base,
        a2a_server::WELL_KNOWN_AGENT_CARD_PATH
    ))
    .await
    .expect("the card is public")
    .json()
    .await
    .expect("an agent card");
    assert_eq!(card.name, "tsukuyomi");

    let body = json!({ "place": "discord:#123", "text": "hello" });
    for presented in [None, Some("a2a-t0ken")] {
        let refused = post_wake(&served, presented, body.clone()).await;
        assert_eq!(
            refused.status(),
            reqwest::StatusCode::UNAUTHORIZED,
            "{presented:?}: the A2A token is not the webhook token"
        );
    }
    assert!(
        sink.calls.lock().expect("unpoisoned").is_empty(),
        "a refused wake inserts nothing"
    );

    let accepted = post_wake(&served, Some("wake-t0ken"), body).await;
    assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
    let answer: Value = accepted.json().await.expect("the wake's id");
    assert_eq!(
        answer,
        json!({ "wake": "wake:01TEST", "place": "discord:#123" })
    );
    assert_eq!(
        sink.calls.lock().expect("unpoisoned").as_slice(),
        [("discord:#123".to_string(), "hello".to_string())]
    );

    // And the webhook token the other way: it does not open the A2A bindings.
    let sent = serde_json::to_value(request("room", "x", "hello")).unwrap();
    let refused = call(&served, Some("wake-t0ken"), "SendMessage", sent).await;
    assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn with_a_token_a_caller_without_it_is_refused() {
    let served = serve(Some("t0ken")).await;
    let sent = serde_json::to_value(request("room", "x", "hello")).unwrap();

    let refused = call(&served, None, "SendMessage", sent.clone()).await;
    assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
    let wrong = call(&served, Some("guess"), "SendMessage", sent.clone()).await;
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);

    let answered: Value = call(&served, Some("t0ken"), "SendMessage", sent)
        .await
        .json()
        .await
        .expect("a JSON-RPC envelope");
    assert!(answered.get("result").is_some(), "{answered}");
}
