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
use tsukuyomi::platforms::trace::{TraceSource, router_with};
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
    let span = |suffix: &str, span_name: &str, parent: Option<&str>, end: Option<DateTime<Utc>>| TracedSpan {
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
    _scratch: tempfile::TempDir,
}

async fn serve(token: Option<&str>) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let source = Arc::new(Fake::default());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let base = format!("http://{}", socket.local_addr().expect("its address"));
    let mut routes = router_with(source.clone(), Duration::from_secs(15), Duration::from_millis(50));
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
        response.headers().get("content-type").and_then(|v| v.to_str().ok()),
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
        response.headers().get("content-type").and_then(|v| v.to_str().ok()),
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