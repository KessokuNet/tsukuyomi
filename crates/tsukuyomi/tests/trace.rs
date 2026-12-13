//! `/trace`, end to end: a real socket, the routes, a fake source, frames
//! parsed the way a client would.
//!
//! What this pins:
//!
//! * the Responses-shaped envelope: named events (`trace.created`,
//!   `span.started`, `span.finished`, `trace.finished`), each carrying
//!   `type` and a monotonic `sequence_number`, `trace_id`/`span_id`
//!   tying a span to its episode, and each span's stored attributes
//!   carried whole in the frame.
//! * a failed episode ends `trace.failed`, not `trace.finished`;
//! * a bad `after` is a 400 with the OpenAI error shape, an untokened
//!   caller is refused when the endpoint has a token, and a source that
//!   cannot answer is a 503 on connect rather than an empty stream;
//! * the tail: an episode published after connect arrives on the same
//!   connection, sequenced after the replay.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use serde_json::{Value, json};
use tsukuyomi::platforms::trace::{TraceSource, router_with_watchers};
use tsukuyomi::tracing::TraceWatchers;
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::{TracedEpisode, TracedSpan};

const TIMEOUT: Duration = Duration::from_secs(20);

/// A source with episodes the test controls.
#[derive(Default)]
struct Fake {
    episodes: Mutex<Vec<TracedEpisode>>,
}

#[async_trait]
impl TraceSource for Fake {
    async fn since(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<TracedEpisode>, String> {
        let all = self.episodes.lock().unwrap_or_else(|p| p.into_inner());
        Ok(all
            .iter()
            .filter(|e| e.started_at >= since)
            .take(limit)
            .cloned()
            .collect())
    }
}

fn episode(name: &str, status: SpanStatus, at: DateTime<Utc>) -> TracedEpisode {
    let span = |suffix: &str, span_name: &str, parent: Option<&str>, end: Option<DateTime<Utc>>| {
        TracedSpan {
            id: format!("span:span{suffix}"),
            span_id: format!("aaaaaaaaaaaaaaaa{suffix}"),
            trace_id: "trace0123456789abcdef0123456789ab".to_string(),
            trace: "trace:tr1".to_string(),
            parent: parent.map(|p| format!("span:{p}")),
            name: span_name.to_string(),
            status,
            error: None,
            attributes: if span_name == "model.call" {
                serde_json::Map::from_iter([(
                    "model.reply".to_string(),
                    serde_json::json!("hello trace"),
                )])
            } else {
                serde_json::Map::new()
            },
            start_at: at,
            end_at: end,
        }
    };
    TracedEpisode {
        id: "trace:tr1".to_string(),
        trace_id: "trace0123456789abcdef0123456789ab".to_string(),
        name: name.to_string(),
        conversation: Some("discord:#trace".to_string()),
        status,
        attributes: serde_json::Map::new(),
        started_at: at,
        ended_at: Some(at + TimeDelta::milliseconds(40)),
        spans: vec![
            span("", name, None, Some(at + TimeDelta::milliseconds(40))),
            span(
                "2",
                "model.call",
                Some(""),
                Some(at + TimeDelta::milliseconds(10)),
            ),
        ],
    }
}

struct Served {
    base: String,
    source: Arc<Fake>,
    /// The live watchers, when this server was wired with them.
    watchers: Option<Arc<TraceWatchers>>,
    _scratch: tempfile::TempDir,
}

async fn serve(token: Option<&str>) -> Served {
    serve_inner(token, None).await
}

/// A server whose `/trace` tail is the live push (watchers), not polling.
async fn serve_live() -> Served {
    serve_inner(None, Some(Arc::new(TraceWatchers::new()))).await
}

async fn serve_inner(token: Option<&str>, watchers: Option<Arc<TraceWatchers>>) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let source = Arc::new(Fake::default());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let base = format!("http://{}", socket.local_addr().expect("its address"));
    let mut routes = router_with_watchers(
        source.clone(),
        watchers.clone(),
        Duration::from_secs(15),
        Duration::from_millis(50),
    );
    if let Some(token) = token {
        async fn bearer(
            state: axum::extract::State<Arc<str>>,
            request: axum::extract::Request,
            next: axum::middleware::Next,
        ) -> axum::response::Response {
            use axum::response::IntoResponse;
            let presented = request
                .headers()
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "));
            if presented == Some(state.0.as_ref()) {
                next.run(request).await
            } else {
                axum::http::StatusCode::UNAUTHORIZED.into_response()
            }
        }
        routes = routes.layer(axum::middleware::from_fn_with_state(
            Arc::<str>::from(token),
            bearer,
        ));
    }
    tokio::spawn(async move { axum::serve(socket, routes).await });
    Served {
        base,
        source,
        watchers,
        _scratch: scratch,
    }
}

/// One SSE frame as a client reads it: the event name and its JSON data.
#[derive(Debug)]
struct Frame {
    event: String,
    data: Value,
}

/// Read frames off a response until `want` of them have arrived or the
/// bound runs out. Frames are collected by accumulating the byte stream
/// and splitting on blank lines, the way any SSE client does.
async fn frames(response: reqwest::Response, want: usize) -> Vec<Frame> {
    let mut stream = response.bytes_stream();
    let mut buf = String::new();
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while out.len() < want && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                buf.push_str(&String::from_utf8_lossy(&chunk));
                while let Some(pos) = buf.find("\n\n") {
                    let block: String = buf.drain(..pos + 2).collect();
                    let mut event = String::new();
                    let mut data = String::new();
                    for line in block.lines() {
                        if let Some(rest) = line.strip_prefix("event:") {
                            event = rest.trim().to_string();
                        } else if let Some(rest) = line.strip_prefix("data:") {
                            data.push_str(rest.trim());
                        }
                    }
                    if !data.is_empty() {
                        out.push(Frame {
                            event,
                            data: serde_json::from_str(&data).expect("frame data is JSON"),
                        });
                    }
                }
            }
            Ok(Some(Err(error))) => panic!("the stream broke: {error}"),
            Ok(None) => break,
            Err(_) => {}
        }
    }
    out
}

async fn get(served: &Served, suffix: &str, token: Option<&str>) -> reqwest::Response {
    let mut req = reqwest::Client::new().get(format!("{}{suffix}", served.base));
    if let Some(token) = token {
        req = req.bearer_auth(token);
    }
    tokio::time::timeout(TIMEOUT, req.send())
        .await
        .expect("the request was sent")
        .expect("the endpoint answered")
}

#[tokio::test]
async fn a_replay_streams_episodes_in_openai_shape() {
    let served = serve(None).await;
    let at = Utc::now() - TimeDelta::minutes(5);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(episode("turn", SpanStatus::Ok, at));
    let response = get(&served, "/trace", None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    let got = frames(response, 6).await;
    let kinds: Vec<&str> = got.iter().map(|f| f.event.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "trace.created",
            "span.started",
            "span.finished",
            "span.started",
            "span.finished",
            "trace.finished"
        ],
        "{got:?}"
    );
    for (i, frame) in got.iter().enumerate() {
        assert_eq!(frame.data["sequence_number"], json!(i), "sequenced");
        assert_eq!(frame.data["type"], json!(frame.event), "type echoes event");
        assert_eq!(
            frame.data["trace_id"],
            json!("trace0123456789abcdef0123456789ab")
        );
    }
    // The root span is the episode's name; the child names its parent.
    assert_eq!(got[1].data["span"]["name"], json!("turn"));
    assert_eq!(got[3].data["span"]["name"], json!("model.call"));
    assert_eq!(
        got[3].data["span"]["parent_id"],
        json!("span:"),
        "the child's parent is the root span"
    );
    // Stored attributes reach the stream whole, not dropped to {}.
    assert_eq!(
        got[4].data["span"]["attributes"]["model.reply"],
        json!("hello trace")
    );
}

#[tokio::test]
async fn a_failed_episode_ends_failed_and_a_bad_after_is_refused() {
    let served = serve(None).await;
    let at = Utc::now() - TimeDelta::minutes(1);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(episode("turn", SpanStatus::Error, at));
    let response = get(&served, "/trace", None).await;
    let got = frames(response, 6).await;
    assert_eq!(got.last().unwrap().event, "trace.failed");

    let refused = get(&served, "/trace?after=not-a-time", None).await;
    assert_eq!(refused.status(), 400);
    let body: Value = refused.json().await.expect("an error body");
    assert_eq!(body["error"]["type"], json!("invalid_request_error"));
    assert_eq!(body["error"]["param"], json!("after"));
}

#[tokio::test]
async fn the_tail_delivers_an_episode_published_after_connect() {
    let served = serve(None).await;
    let response = get(&served, "/trace", None).await;
    assert_eq!(response.status(), 200);
    let reader = tokio::spawn(frames(response, 6));
    // Publish after connecting: only the tail can deliver this.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let at = Utc::now() + TimeDelta::seconds(1);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(episode("turn", SpanStatus::Ok, at));
    let got = tokio::time::timeout(TIMEOUT, reader)
        .await
        .expect("the reader finished")
        .expect("the reader ran");
    assert_eq!(got.len(), 6, "the live episode arrived whole");
    assert_eq!(got[0].data["sequence_number"], json!(0));
    assert_eq!(got[5].data["sequence_number"], json!(5));
}

/// Read `want` CBOR data items off a response, one `from_reader` per
/// item over the accumulated bytes — a CBOR sequence is items back to
/// back, no envelope.
async fn cbor_items(response: reqwest::Response, want: usize) -> Vec<Value> {
    let mut stream = response.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let mut out = Vec::new();
    while out.len() < want && tokio::time::Instant::now() < deadline {
        let mut rest: &[u8] = &buf;
        out.clear();
        while let Ok(item) = ciborium::from_reader::<Value, _>(&mut rest) {
            out.push(item);
        }
        if out.len() >= want {
            break;
        }
        match tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
            Ok(Some(Ok(chunk))) => buf.extend_from_slice(&chunk),
            Ok(Some(Err(error))) => panic!("the stream broke: {error}"),
            Ok(None) => break,
            Err(_) => {}
        }
    }
    out
}

#[tokio::test]
async fn the_cbor_sequence_renders_the_same_events_as_sse() {
    let served = serve(None).await;
    let at = Utc::now() - TimeDelta::minutes(5);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(episode("turn", SpanStatus::Ok, at));
    let response = get(&served, "/trace?format=cbor-seq", None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/cbor-seq")
    );
    let got = cbor_items(response, 6).await;
    let kinds: Vec<&str> = got
        .iter()
        .map(|f| f["type"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        kinds,
        [
            "trace.created",
            "span.started",
            "span.finished",
            "span.started",
            "span.finished",
            "trace.finished"
        ],
        "{got:?}"
    );
    for (i, frame) in got.iter().enumerate() {
        assert_eq!(frame["sequence_number"], json!(i), "sequenced");
        assert_eq!(
            frame["trace_id"],
            json!("trace0123456789abcdef0123456789ab")
        );
    }
    // An unknown format is refused by name, like a bad `after`.
    let refused = get(&served, "/trace?format=yaml", None).await;
    assert_eq!(refused.status(), 400);
    let body: Value = refused.json().await.expect("an error body");
    assert_eq!(body["error"]["param"], json!("format"));
}

#[tokio::test]
async fn without_the_token_there_is_no_trace() {
    let served = serve(Some("sekrit")).await;
    let refused = get(&served, "/trace", None).await;
    assert_eq!(refused.status(), 401);
    let allowed = get(&served, "/trace", Some("sekrit")).await;
    assert_eq!(allowed.status(), 200);
}
/// One verbose episode as the writer now produces them: an intake with
/// arrival/judge/batch spans carrying attributes.
fn verbose_episode(at: DateTime<Utc>) -> TracedEpisode {
    let span = |suffix: &str, span_name: &str, parent: Option<&str>, attrs: Vec<(&str, &str)>| {
        let mut attributes = serde_json::Map::new();
        for (key, value) in attrs {
            attributes.insert(
                key.to_string(),
                serde_json::Value::String(value.to_string()),
            );
        }
        TracedSpan {
            id: format!("span:span{suffix}"),
            span_id: format!("bbbbbbbbbbbbbbbb{suffix}"),
            trace_id: "tracefedcba9876543210fedcba98765432".to_string(),
            trace: "trace:tr2".to_string(),
            parent: parent.map(|p| format!("span:{p}")),
            name: span_name.to_string(),
            status: SpanStatus::Ok,
            error: None,
            attributes,
            start_at: at,
            end_at: Some(at + TimeDelta::milliseconds(5)),
        }
    };
    TracedEpisode {
        id: "trace:tr2".to_string(),
        trace_id: "tracefedcba9876543210fedcba98765432".to_string(),
        name: "intake".to_string(),
        conversation: Some("discord:#trace".to_string()),
        status: SpanStatus::Ok,
        attributes: serde_json::Map::new(),
        started_at: at,
        ended_at: Some(at + TimeDelta::milliseconds(40)),
        spans: vec![
            span("", "intake", None, vec![]),
            span(
                "2",
                "arrival",
                Some(""),
                vec![
                    ("arrival.message_id", "1844"),
                    ("arrival.person", "discord:@2545"),
                    ("arrival.text", "did anyone see the deploy channel?"),
                    ("arrival.outcome", "accepted"),
                ],
            ),
            span(
                "3",
                "judge",
                Some(""),
                vec![
                    ("judge.decision", "declined"),
                    ("judge.related_milli", "120"),
                ],
            ),
            span("4", "batch", Some(""), vec![("batch.events", "3")]),
        ],
    }
}

#[tokio::test]
async fn verbose_span_kinds_render_their_attributes_whole() {
    let served = serve(None).await;
    let at = Utc::now() - TimeDelta::minutes(5);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(verbose_episode(at));
    let response = get(&served, "/trace", None).await;
    assert_eq!(response.status(), 200);
    // trace.created + 4 span pairs + trace.finished.
    let got = frames(response, 10).await;
    assert_eq!(got.len(), 10, "{got:?}");
    let names: Vec<Value> = got
        .iter()
        .filter(|f| f.event == "span.started")
        .map(|f| f.data["span"]["name"].clone())
        .collect();
    assert_eq!(
        names,
        [
            json!("intake"),
            json!("arrival"),
            json!("judge"),
            json!("batch")
        ]
    );
    // Attributes ride the finished frame whole, as stored.
    let arrival = got
        .iter()
        .find(|f| f.event == "span.finished" && f.data["span"]["name"] == json!("arrival"));
    let arrival = arrival.expect("the arrival span finished");
    assert_eq!(
        arrival.data["span"]["attributes"]["arrival.text"],
        json!("did anyone see the deploy channel?")
    );
    assert_eq!(
        arrival.data["span"]["attributes"]["arrival.outcome"],
        json!("accepted")
    );
    let judge = got
        .iter()
        .find(|f| f.event == "span.finished" && f.data["span"]["name"] == json!("judge"));
    let judge = judge.expect("the judge span finished");
    assert_eq!(
        judge.data["span"]["attributes"]["judge.decision"],
        json!("declined")
    );
}

#[tokio::test]
async fn the_live_tail_pushes_frames_and_never_repeats_the_replay() {
    let served = serve_live().await;
    let watchers = served.watchers.clone().expect("live server has watchers");
    let at = Utc::now() - TimeDelta::minutes(5);
    served
        .source
        .episodes
        .lock()
        .unwrap()
        .push(episode("turn", SpanStatus::Ok, at));
    let response = get(&served, "/trace", None).await;
    assert_eq!(response.status(), 200);
    // Registration happened before the replay (in the handler), so these
    // pushes are buffered behind it, deterministically.
    // A duplicate of the replayed episode's trace.created: dropped.
    watchers.fanout(
        "trace.created",
        json!({
            "trace_id": "trace0123456789abcdef0123456789ab",
            "trace": {"id": "trace:tr1", "name": "turn"},
        }),
    );
    // A new episode's frames, pushed live, deltas included.
    watchers.fanout(
        "trace.created",
        json!({
            "trace_id": "tracenew00000000000000000000000001",
            "trace": {"id": "trace:new", "name": "intake"},
        }),
    );
    watchers.fanout(
        "model.delta",
        json!({
            "trace_id": "tracenew00000000000000000000000001",
            "span_id": "cccccccccccccccc",
            "delta": {"kind": "text", "text": "hello "},
        }),
    );
    watchers.fanout(
        "trace.finished",
        json!({
            "trace_id": "tracenew00000000000000000000000001",
            "trace": {"id": "trace:new", "name": "intake"},
        }),
    );
    // 6 replay frames + created + delta + finished; the duplicate is not among them.
    let got = frames(response, 9).await;
    assert_eq!(got.len(), 9, "{got:?}");
    assert_eq!(got[6].event, "trace.created");
    assert_eq!(
        got[6].data["trace_id"],
        json!("tracenew00000000000000000000000001")
    );
    assert_eq!(got[7].event, "model.delta");
    assert_eq!(got[7].data["delta"]["text"], json!("hello "));
    assert_eq!(got[8].event, "trace.finished");
    for (i, frame) in got.iter().enumerate() {
        assert_eq!(frame.data["sequence_number"], json!(i), "sequenced");
    }
}

/// The layer itself, scoped (no global install): spans and events
/// emitted under the trace target persist and fan out, deltas live
/// only, in writer order. The store is in-memory SurrealDB with the
/// real schema applied — no live service.
// The embedded engine's schema sync recurses deeper than a test thread's
// default stack; run the body on a thread with room for it (as in
// `tests/artifacts.rs`).
#[test]
fn the_layer_persists_and_pushes_what_macros_emit() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(the_layer_persists_and_pushes_what_macros_emit_async());
        })
        .expect("spawn the test thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn the_layer_persists_and_pushes_what_macros_emit_async() {
    // Writer failures log at warn under `tsukuyomi::layer`; outside the
    // scoped subscriber below that needs a global default to land on.
    let _ = tracing_subscriber::fmt::try_init();
    let db = surrealdb::engine::any::connect("memory")
        .await
        .expect("an in-memory store");
    db.use_ns("tsukuyomi")
        .await
        .expect("a namespace to make the database in");
    db.use_db("trace_layer").await.expect("the trace database");
    tsukuyomi::schema::bootstrap(&db, "trace_layer")
        .await
        .expect("the namespace/database are made");
    // Embedded engine: memory bucket backend (see sync_memory_bucket).
    tsukuyomi::schema::sync_memory_bucket(&db)
        .await
        .expect("the schema is applied");
    let traces = tsukuyomi_store::Traces::new(db.clone());
    let watchers = Arc::new(TraceWatchers::new());
    let (_id, mut rx) = watchers.register();
    let layer = tsukuyomi::tracing::TraceLayer::new(traces, watchers.clone());
    let subscriber = {
        use tracing_subscriber::prelude::*;
        tracing_subscriber::registry().with(layer)
    };
    // Synchronous emission inside the scoped subscriber: spans are
    // created, entered and dropped within the closure, which is the
    // scope `with_default` actually covers.
    tracing::subscriber::with_default(subscriber, || {
        let span = tracing::debug_span!(
            target: "tsukuyomi::trace",
            "turn",
            trace.episode = true,
            trace.conversation = "discord:#layer",
            turn.outcome = tracing::field::Empty
        );
        span.in_scope(|| {
            tracing::event!(name: "model.delta", target: "tsukuyomi::trace", tracing::Level::DEBUG, trace.live_only = true, delta.kind = "reasoning", delta.text = "thinking");
            tracing::event!(name: "turn.settled", target: "tsukuyomi::trace", tracing::Level::DEBUG, turn.outcome = "done", turn.answer = "hi", error = "");
        });
        span.record("turn.outcome", "done");
        drop(span);
    });
    let mut got = Vec::new();
    let collect = async {
        while got.len() < 7 {
            let frame = rx.recv().await.expect("the layer pushes frames");
            got.push(frame);
        }
    };
    // On timeout, fall through with whatever arrived: the kinds
    // assertion below names the stall point instead of a bare Elapsed.
    let _ = tokio::time::timeout(Duration::from_secs(20), collect).await;
    let kinds: Vec<&str> = got.iter().map(|f| f.kind.as_str()).collect();
    // The delta fans out synchronously from the event callback, ahead
    // of the writer-persisted frames behind it — it is self-identifying
    // (span/episode names ride it) precisely so a fold needs no lookup
    // and no ordering against its span's start. Everything else is
    // writer order: created, root started, settled span, root closed,
    // trace finished.
    assert_eq!(
        kinds,
        [
            "model.delta",
            "trace.created",
            "span.started",
            "span.started",
            "span.finished",
            "span.finished",
            "trace.finished"
        ],
        "{got:?}"
    );
    assert_eq!(got[0].body["delta"]["text"], json!("thinking"));
    assert_eq!(got[0].body["span_name"], json!("turn"));
    assert_eq!(got[0].body["episode_name"], json!("turn"));
    // The settled event became a span under the turn, its answer whole.
    assert_eq!(got[2].body["span"]["name"], json!("turn"));
    assert_eq!(got[3].body["span"]["name"], json!("turn.settled"));
    assert_eq!(
        got[4].body["span"]["attributes"]["turn.answer"],
        json!("hi")
    );
    // Fields recorded on the open span after creation land on its
    // finished frame (the SpanModel/SpanTools outcome-recording path).
    assert_eq!(
        got[5].body["span"]["attributes"]["turn.outcome"],
        json!("done")
    );
    // Replay agrees with live: the stored rows carry the recorded
    // fields too. (The writer's JSON-to-Object conversion used to
    // drop them silently, leaving live frames richer than the store.)
    let stored = tsukuyomi_store::Traces::new(db)
        .since(Utc::now() - TimeDelta::minutes(5), 10)
        .await
        .expect("the stored episodes");
    let episode = stored
        .iter()
        .find(|e| e.name == "turn")
        .expect("the turn episode stored");
    let root = episode
        .spans
        .iter()
        .find(|s| s.name == "turn")
        .expect("the root span stored");
    assert_eq!(root.attributes.get("turn.outcome"), Some(&json!("done")));
    let settled = episode
        .spans
        .iter()
        .find(|s| s.name == "turn.settled")
        .expect("the settled span stored");
    assert_eq!(settled.attributes.get("turn.answer"), Some(&json!("hi")));
    watchers.unregister(_id);
}
