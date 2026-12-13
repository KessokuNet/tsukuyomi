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
//! error — plus `model.delta` for one live-only streamed fragment
//! (text, reasoning or tool-argument growth, tagged with its
//! `model.call` span's ids): deltas are pushed as they arrive and
//! never persisted, so replay shows the finished span's aggregated
//! content instead. Both renderings (SSE and CBOR sequence) carry
//! deltas identically, being the same frames encoded two ways. A span's `parent` names its parent span's tracer id; the root
//! span is the episode's own name (`turn`, `wake`). Span attributes carry
//! the turn's outputs as the writer kept them — the reasoning, the
//! reply text and its calls, tool arguments and results (never a
//! request: no history, prompt or request projection),
//! stored whole and uncapped (dreaming's prune is the retention bound)
//! — because this stream
//! is the turn as it streamed, for debugging. `span_body` emits the
//! span's stored attributes whole, so what the writer kept is what a
//! reader gets (on the `span.finished` frame, where the writer set them).
//!
//! **History, then live.** On connect the handler registers as a live
//! watcher first (when watchers are wired — the bot wires them), then
//! replays episodes that started at or after `?after=` (an RFC3339
//! instant; default: the last [`HISTORY`] episodes) from the store, then
//! forwards the watcher's buffered live frames: the trace layer's writer
//! task pushes every frame it persists to registered watchers directly,
//! so the live tail is a push, not a poll, in the one-process deployment
//! this endpoint serves in. The boundary cannot double-send: a frame
//! is published only after its row is persisted, so anything a watcher
//! buffered during the replay whose `(kind, trace_id, span_id)` the
//! replay already carried is dropped, and a live frame for a trace the
//! replay never named and whose `trace.created` this watcher never saw
//! (it began before the `?after=` window) is dropped too. Unwired
//! (tests, other hosts), the tail polls the source every
//! [`POLL`] instead — the same frames, a second slower.
//!
//! The platform reads traces; it never writes them. The source is injected
//! ([`TraceSource`]) and wired in `bot.rs` to the store's reader, exactly
//! as `/v1` is wired to a `Wire` it does not own. Behind the same bearer
//! token as every other route here: a trace says what the bot did — and,
//! in its span attributes, what it was told, thought and answered —
//! which is not for anonymous readers.

use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc as tokio_mpsc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::header;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::{TracedEpisode, TracedSpan};

use crate::tracing::{LiveFrame, TraceWatchers};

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
    async fn since(&self, since: DateTime<Utc>, limit: usize)
    -> Result<Vec<TracedEpisode>, String>;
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
    /// The trace layer's live watchers, when wired: a connection registers
    /// before its replay and receives pushed frames after it. `None`
    /// (the poll fallback) when no tracer publishes here.
    watchers: Option<Arc<TraceWatchers>>,
}

/// One watcher's registration; dropping it unregisters, so a disconnect
/// at any point in the stream's life leaves no watcher behind.
struct LiveGuard {
    watchers: Arc<TraceWatchers>,
    id: u64,
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.watchers.unregister(self.id);
    }
}

/// The `/trace` routes over `source`, with `keepalive` comments.
pub fn router(source: Arc<dyn TraceSource>) -> Router {
    router_with(source, KEEPALIVE, POLL)
}

/// [`router`], with a keepalive and poll interval of the caller's choosing
/// (a test's poll is short).
pub fn router_with(source: Arc<dyn TraceSource>, keepalive: Duration, poll: Duration) -> Router {
    router_with_watchers(source, None, keepalive, poll)
}

/// [`router_with_watchers`] at the default keepalive and poll cadence:
/// what the bot's endpoint wires in.
pub fn router_live(source: Arc<dyn TraceSource>, watchers: Arc<TraceWatchers>) -> Router {
    router_with_watchers(source, Some(watchers), KEEPALIVE, POLL)
}

/// [`router_with`], with the tracer's live watchers: connections
/// register here and are pushed frames as the writer persists them,
/// instead of polling the source (see the module docs).
pub fn router_with_watchers(
    source: Arc<dyn TraceSource>,
    watchers: Option<Arc<TraceWatchers>>,
    keepalive: Duration,
    poll: Duration,
) -> Router {
    let state = Arc::new(Trace {
        source,
        keepalive,
        poll,
        watchers,
    });
    Router::new().route("/trace", get(trace)).with_state(state)
}

/// One frame of the stream: an event name and its JSON body, sequenced.
/// The body is the whole event — both renderings encode it as-is (SSE as
/// the frame's `data:`, CBOR as one data item), so they agree by
/// construction.
struct Frame {
    kind: String,
    body: Value,
}

impl Frame {
    /// As one SSE frame.
    fn sse(&self) -> Event {
        Event::default()
            .event(self.kind.clone())
            .data(self.body.to_string())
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
    fn frame(&mut self, kind: &str, mut body: Value) -> Frame {
        body["type"] = json!(kind);
        body["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        Frame {
            kind: kind.to_string(),
            body,
        }
    }
}

/// `GET /trace`: replay, then tail. `?after=` is an RFC3339 instant;
/// `?limit=` bounds the replay (and, live, each poll batch).
async fn trace(State(state): State<Arc<Trace>>, Query(query): Query<TraceQuery>) -> Response {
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
    // Register as a live watcher before the replay reads the store, so
    // nothing published between the replay snapshot and the tail below
    // is lost; the replay/live boundary is de-duplicated by frame key
    // (see the module docs). The guard unregisters on disconnect.
    let (live_guard, live_rx) = match &state.watchers {
        Some(watchers) => {
            let (id, rx) = watchers.register();
            (
                Some(LiveGuard {
                    watchers: Arc::clone(watchers),
                    id,
                }),
                Some(rx),
            )
        }
        None => (None, None),
    };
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
    // The replay's frame keys and trace ids: what the live tail must not
    // send twice, and which traces it may speak for (see module docs).
    let mut replayed: HashSet<(String, String, String)> = HashSet::new();
    let mut known: HashSet<String> = HashSet::new();
    for frame in &opening {
        let key = (
            frame.body["type"].as_str().unwrap_or_default().to_string(),
            frame.body["trace_id"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            frame.body["span_id"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        );
        known.insert(key.1.clone());
        replayed.insert(key);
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
        pending: VecDeque<Frame>,
        /// The live watcher's channel and registration, when wired. The
        /// guard rides along so disconnect unregisters at any point.
        live_rx: Option<tokio_mpsc::Receiver<LiveFrame>>,
        live_guard: Option<LiveGuard>,
        /// Replay frame keys already sent on this connection.
        replayed: HashSet<(String, String, String)>,
        /// Traces this connection may forward live frames for: replayed
        /// ones, plus those whose `trace.created` arrived live.
        known: HashSet<String>,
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
        live_rx,
        live_guard,
        replayed,
        known,
    };
    let frames = stream::unfold(tail, |mut tail| async move {
        loop {
            if let Some(frame) = tail.pending.pop_front() {
                tail.last_emit = tokio::time::Instant::now();
                return Some((Ok::<_, Infallible>(frame), tail));
            }
            if tail.live_rx.is_some() {
                // Live first: a pushed frame, awaited only for one poll
                // cadence so a quiet CBOR stream still owes its keepalive.
                let received = {
                    let rx = tail.live_rx.as_mut().expect("checked above");
                    tokio::time::timeout(tail.poll, rx.recv()).await
                };
                match received {
                    Ok(Some(live)) => {
                        let key = (
                            live.kind.clone(),
                            live.body["trace_id"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string(),
                            live.body["span_id"]
                                .as_str()
                                .unwrap_or_default()
                                .to_string(),
                        );
                        if tail.replayed.contains(&key) {
                            continue;
                        }
                        let forward = match live.kind.as_str() {
                            "trace.created" => tail.known.insert(key.1.clone()),
                            "trace.finished" | "trace.failed" => tail.known.remove(&key.1),
                            _ => tail.known.contains(&key.1),
                        };
                        if forward {
                            tail.pending
                                .push_back(tail.sequenced.frame(&live.kind, live.body));
                        }
                        continue;
                    }
                    Ok(None) => {
                        // The watcher was unregistered under us (its queue
                        // overflowed on structural frames; see
                        // `TraceWatchers`): fall back to polling rather
                        // than end a stream the client still holds open.
                        tracing::warn!(
                            "the live trace watcher ended; the tail falls back to polling the store"
                        );
                        tail.live_rx = None;
                        tail.live_guard = None;
                        continue;
                    }
                    Err(_elapsed) => {
                        if let Some(keepalive) = tail.keepalive
                            && tail.last_emit.elapsed() >= keepalive
                        {
                            let frame = tail.sequenced.frame("keepalive", json!({}));
                            return Some((Ok(frame), tail));
                        }
                        continue;
                    }
                }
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
                        Ok(tail.sequenced.frame("trace.error", json!({ "error": why }))),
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

/// Both bodies are built by the tracer's own frame builders
/// (`crate::tracing`), so replay (here, from rows) and the live push
/// (from the writer, as rows land) cannot disagree about a frame's shape.
fn trace_body(episode: &TracedEpisode) -> Value {
    crate::tracing::trace_body_json(
        &episode.id,
        &episode.name,
        episode.conversation.as_deref(),
        episode.status,
        &object_value(&episode.attributes),
        episode.started_at,
        episode.ended_at,
    )
}

fn span_body(span: &TracedSpan) -> Value {
    crate::tracing::span_body_json(
        &span.span_id,
        &span.name,
        span.parent.as_deref(),
        span.status,
        span.error.as_deref(),
        &object_value(&span.attributes),
        span.start_at,
        span.end_at,
    )
}

/// A span's/episode's attributes, already JSON as read from the store.
fn object_value(attributes: &serde_json::Map<String, serde_json::Value>) -> Value {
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
