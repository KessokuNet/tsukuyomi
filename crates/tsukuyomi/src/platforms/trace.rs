//! `/trace`: the turn traces as a stream, for debugging.
//!
//! One connection shows what the bot did: every episode (a turn, a
//! declined wake) and the spans inside it, as they are written. By
//! default the stream is SSE; `?format=cbor-seq` renders the same events
//! as a CBOR sequence (`application/cbor-seq`): one CBOR data item per
//! event, concatenated, each the event's JSON body as a CBOR map —
//! `ciborium` over the same `serde_json::Value` bodies, so the two
//! renderings cannot disagree about an event's content. The wire
//! shape follows the one this endpoint already speaks on `/v1/responses`
//! — named, sequenced events with a JSON body — with trace nouns in place
//! of response nouns:
//!
//! ```text
//! event: trace.created
//! data: {"type":"trace.created","sequence_number":0,"trace_id":"…",
//!        "trace":{"id":"…","name":"turn","conversation":"discord:#1",
//!                  "started_at":"…","status":"unset"}}
//!
//! event: span.started
//! data: {"type":"span.started","sequence_number":3,"trace_id":"…",
//!        "span_id":"…","span":{"name":"model.call","started_at":"…"}}
//! ```
//!
//! Events: `trace.created`, `span.started`, `span.finished`,
//! `trace.finished`, and `trace.failed` for an episode that ended in an
//! error. A span's `parent` names its parent span's tracer id; the root
//! span is the episode's own name (`turn`, `wake`). Span attributes carry
//! the turn's content as the writer kept it — the request projection, the
//! reasoning, the reply text and its calls, tool arguments and results,
//! each capped by the writer with the cut stated — because this stream
//! is the turn as it streamed, for debugging. `span_body` emits the
//! span's stored attributes whole, so what the writer kept is what a
//! reader gets (on the `span.finished` frame, where the writer set them).
//!
//! **History, then live.** On connect the handler replays episodes that
//! started at or after `?after=` (an RFC3339 instant; default: the last
//! [`HISTORY`] episodes), then tails: it polls the source for episodes
//! starting after the replay point and emits them the same way. Polling,
//! not a bus subscription, is this version's live mechanism — it works
//! under either scheduler backend and needs no second consumer to keep
//! alive — and its limit is stated in parity.md rather than hidden.
//!
//! The platform reads traces; it never writes them. The source is injected
//! ([`TraceSource`]) and wired in `bot.rs` to the store's reader, exactly
//! as `/v1` is wired to a `Wire` it does not own. Behind the same bearer
//! token as every other route here: a trace says what the bot did — and,
//! in its span attributes, what it was told, thought and answered —
//! which is not for anonymous readers.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::header;
use axum::body::Body;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, SecondsFormat, Utc};
use futures::{StreamExt, stream};
use serde::Deserialize;
use serde_json::{json, Value};
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::{TracedEpisode, TracedSpan};

/// How many past episodes a connection replays when it names no `after`.
const HISTORY: usize = 20;
/// The most a connection may ask for with `?limit=`.
const MAX_HISTORY: usize = 200;
/// How often the tail asks the source for newer episodes.
const POLL: Duration = Duration::from_secs(1);
/// How long a stream may be quiet before a comment says it is still alive,
/// the same as `/v1`'s.
pub const KEEPALIVE: Duration = Duration::from_secs(15);

/// Where episodes come from: the store's reader in production, a fake in
/// tests. The platform depends on this, never on SurrealDB itself.
#[async_trait]
pub trait TraceSource: Send + Sync + 'static {
    /// Episodes that started at or after `since`, at most `limit`, oldest
    /// first, each with its spans.
    async fn since(&self, since: DateTime<Utc>, limit: usize) -> Result<Vec<TracedEpisode>, String>;
}

/// `GET /trace`'s query: where the replay starts, and how much of it.
#[derive(Debug, Default, Deserialize)]
struct TraceQuery {
    after: Option<String>,
    limit: Option<usize>,
    /// `cbor-seq` for the CBOR-sequence rendering; absent or `sse` is SSE.
    format: Option<String>,
}

/// How a connection's events are encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    /// Server-sent events: named frames with JSON data (the default).
    Sse,
    /// A CBOR sequence: one data item per event, concatenated.
    CborSeq,
}

/// What the routes share.
struct Trace {
    source: Arc<dyn TraceSource>,
    keepalive: Duration,
    poll: Duration,
}

/// The `/trace` routes over `source`, with `keepalive` comments.
pub fn router(source: Arc<dyn TraceSource>) -> Router {
    router_with(source, KEEPALIVE, POLL)
}

/// [`router`], with a keepalive and poll interval of the caller's choosing
/// (a test's poll is short).
pub fn router_with(source: Arc<dyn TraceSource>, keepalive: Duration, poll: Duration) -> Router {
    let state = Arc::new(Trace {
        source,
        keepalive,
        poll,
    });
    Router::new().route("/trace", get(trace)).with_state(state)
}

/// One frame of the stream: an event name and its JSON body, sequenced.
/// The body is the whole event — both renderings encode it as-is (SSE as
/// the frame's `data:`, CBOR as one data item), so they agree by
/// construction.
struct Frame {
    kind: &'static str,
    body: Value,
}

impl Frame {
    /// As one SSE frame.
    fn sse(&self) -> Event {
        Event::default().event(self.kind).data(self.body.to_string())
    }

    /// As one CBOR data item: the body map, nothing around it. Appending
    /// items is the sequence.
    fn cbor(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        // A `Value` of JSON types always encodes; a failure here would be
        // a bug, and an empty item would silently corrupt the sequence —
        // so encode into a scratch first and emit only on success.
        let mut scratch = Vec::new();
        if ciborium::into_writer(&self.body, &mut scratch).is_ok() {
            bytes = scratch;
        }
        bytes
    }
}

struct Sequenced {
    sequence: u64,
}

impl Sequenced {
    fn frame(&mut self, kind: &'static str, mut body: Value) -> Frame {
        body["type"] = json!(kind);
        body["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        Frame { kind, body }
    }
}

/// `GET /trace`: replay, then tail. `?after=` is an RFC3339 instant;
/// `?limit=` bounds the replay (and, live, each poll batch).
async fn trace(
    State(state): State<Arc<Trace>>,
    Query(query): Query<TraceQuery>,
) -> Response {
    let format = match query.format.as_deref() {
        None | Some("sse") => Format::Sse,
        Some("cbor-seq") => Format::CborSeq,
        Some(other) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                axum::Json(json!({ "error": {
                    "message": format!("format `{other}` is not known: use `cbor-seq`, or omit it for SSE"),
                    "type": "invalid_request_error",
                    "param": "format",
                }})),
            )
                .into_response();
        }
    };
    let limit = query.limit.unwrap_or(HISTORY).clamp(1, MAX_HISTORY);
    let since = match &query.after {
        Some(text) => match DateTime::parse_from_rfc3339(text) {
            Ok(at) => at.with_timezone(&Utc),
            Err(_) => {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    axum::Json(json!({ "error": {
                        "message": format!("after `{text}` is not an RFC3339 time"),
                        "type": "invalid_request_error",
                        "param": "after",
                    }})),
                )
                    .into_response();
            }
        },
        None => Utc::now() - chrono::TimeDelta::days(30),
    };
    let source = state.source.clone();
    let poll = state.poll;
    // Replay first, synchronously: a broken store answers 503 here rather
    // than a stream that opens and says nothing.
    let replay = match source.since(since, limit).await {
        Ok(episodes) => episodes,
        Err(why) => {
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({ "error": {
                    "message": why,
                    "type": "server_error",
                    "param": null,
                }})),
            )
                .into_response();
        }
    };
    let cursor = replay
        .last()
        .map(|episode| episode.started_at)
        .unwrap_or(since);
    let mut sequenced = Sequenced { sequence: 0 };
    let mut opening: Vec<Frame> = Vec::new();
    for episode in &replay {
        emit_episode(&mut sequenced, episode, &mut opening);
    }
    struct Tail {
        source: Arc<dyn TraceSource>,
        sequenced: Sequenced,
        cursor: DateTime<Utc>,
        limit: usize,
        poll: Duration,
        /// SSE keepalives are axum's comment frames; a CBOR sequence has
        /// no comment channel, so its keepalive is a sequenced
        /// `keepalive` item, emitted on this cadence when the tail has
        /// been quiet. `None` on the SSE path (axum's, unchanged).
        keepalive: Option<Duration>,
        last_emit: tokio::time::Instant,
        pending: std::collections::VecDeque<Frame>,
    }
    let tail = Tail {
        source,
        sequenced,
        cursor,
        limit,
        poll,
        keepalive: (format == Format::CborSeq).then_some(state.keepalive),
        last_emit: tokio::time::Instant::now(),
        pending: opening.into(),
    };
    let frames = stream::unfold(tail, |mut tail| async move {
        loop {
            if let Some(frame) = tail.pending.pop_front() {
                tail.last_emit = tokio::time::Instant::now();
                return Some((Ok::<_, Infallible>(frame), tail));
            }
            tokio::time::sleep(tail.poll).await;
            match tail.source.since(tail.cursor, tail.limit).await {
                Ok(episodes) => {
                    let mut events = Vec::new();
                    for episode in &episodes {
                        // `since` is inclusive, so the episode at the cursor
                        // was already emitted (replay, or the last poll):
                        // only strictly newer ones are new.
                        if episode.started_at <= tail.cursor {
                            continue;
                        }
                        tail.cursor = episode.started_at;
                        emit_episode(&mut tail.sequenced, episode, &mut events);
                    }
                    if events.is_empty() {
                        // Nothing new. On the CBOR path a quiet stream
                        // still owes proof of life: a sequenced keepalive
                        // item a decoder can skip by `type`.
                        if let Some(keepalive) = tail.keepalive
                            && tail.last_emit.elapsed() >= keepalive
                        {
                            events.push(tail.sequenced.frame("keepalive", json!({})));
                        }
                        // Otherwise: loop and poll again rather than emit.
                    }
                    tail.pending = events.into();
                }
                Err(why) => {
                    tracing::warn!(%why, "the trace tail lost the store; retrying");
                    return Some((
                        Ok(tail.sequenced.frame(
                            "trace.error",
                            json!({ "error": why }),
                        )),
                        tail,
                    ));
                }
            }
        }
    });
    let mut response = match format {
        Format::Sse => Sse::new(frames.map(|frame| frame.map(|f| f.sse())))
            .keep_alive(KeepAlive::new().interval(state.keepalive).text("keepalive"))
            .into_response(),
        Format::CborSeq => {
            let bytes = frames.map(|frame| frame.map(|f| f.cbor()));
            let mut response = Response::new(Body::from_stream(bytes));
            response.headers_mut().insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/cbor-seq"),
            );
            response
        }
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-cache"),
    );
    response
}

/// One episode as its frames: created, each span started then finished
/// (interleaved by start time), then finished — or failed, when the
/// episode ended in error. A span still open at read time has no finished
/// frame yet; the tail's next poll re-reads the episode whole, so its
/// finish arrives then, sequenced after its start.
fn emit_episode(seq: &mut Sequenced, episode: &TracedEpisode, out: &mut Vec<Frame>) {
    out.push(seq.frame(
        "trace.created",
        json!({
            "trace_id": episode.trace_id,
            "trace": trace_body(episode),
        }),
    ));
    let mut spans: Vec<&TracedSpan> = episode.spans.iter().collect();
    spans.sort_by_key(|span| span.start_at);
    // A span that finished keeps its own frame pair; spans are emitted in
    // start order so a reader can follow the nesting as it was written.
    for span in spans {
        out.push(seq.frame(
            "span.started",
            json!({
                "trace_id": episode.trace_id,
                "span_id": span.span_id,
                "span": span_body(span),
            }),
        ));
        if span.end_at.is_some() {
            out.push(seq.frame(
                "span.finished",
                json!({
                    "trace_id": episode.trace_id,
                    "span_id": span.span_id,
                    "span": span_body(span),
                }),
            ));
        }
    }
    let kind = match episode.status {
        SpanStatus::Error => "trace.failed",
        _ => "trace.finished",
    };
    out.push(seq.frame(
        kind,
        json!({
            "trace_id": episode.trace_id,
            "trace": trace_body(episode),
        }),
    ));
}

fn trace_body(episode: &TracedEpisode) -> Value {
    json!({
        "id": episode.id,
        "name": episode.name,
        "conversation": episode.conversation,
        "status": status_text(episode.status),
        "attributes": object_value(&episode.attributes),
        "started_at": rfc3339(episode.started_at),
        "ended_at": episode.ended_at.map(rfc3339),
    })
}

fn span_body(span: &TracedSpan) -> Value {
    json!({
        "id": span.span_id,
        "name": span.name,
        "parent_id": span.parent,
        "status": status_text(span.status),
        "error": span.error,
        "attributes": object_value(&span.attributes),
        "started_at": rfc3339(span.start_at),
        "ended_at": span.end_at.map(rfc3339),
    })
}

fn status_text(status: SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Unset => "unset",
    }
}

fn rfc3339(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// A span's/episode's attributes, already JSON as read from the store.
fn object_value(
    attributes: &serde_json::Map<String, serde_json::Value>,
) -> Value {
    Value::Object(attributes.clone())
}

/// The store's reader as a [`TraceSource`]: what `bot.rs` wires in.
pub struct StoreSource {
    traces: tsukuyomi_store::Traces,
}

impl StoreSource {
    /// Traces read from `traces`.
    pub fn new(traces: tsukuyomi_store::Traces) -> Self {
        Self { traces }
    }
}

#[async_trait]
impl TraceSource for StoreSource {
    async fn since(
        &self,
        since: DateTime<Utc>,
        limit: usize,
    ) -> std::result::Result<Vec<TracedEpisode>, String> {
        self.traces
            .since(since, limit)
            .await
            .map_err(|error| error.to_string())
    }
}
