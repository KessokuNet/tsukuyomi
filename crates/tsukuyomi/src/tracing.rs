//! Traces: everything the bot processed, as a `tracing-subscriber`
//! layer — instrumentation is ordinary `tracing` spans and events at
//! the sites, and [`TraceLayer`] is the one place that turns them into
//! persisted span rows and live `/trace` frames.
//!
//! The contract, in one place:
//!
//! * **Filter.** The layer admits only metadata whose target starts
//!   with [`TRACE_TARGET`] (`tsukuyomi::trace`); every other target in
//!   the process (rig, tokio, twilight, and this workspace's own
//!   operational logging) is ignored in the callbacks. `enabled`
//!   stays `true` for everything — returning false there would poison
//!   callsite interest for the fmt layer sharing the subscriber;
//!   per-layer filtering happens in the callbacks instead.
//! * **Level.** Everything trace-target is `DEBUG` (`debug_span!` /
//!   `event!(Level::DEBUG, …)`): spans are structural intervals and
//!   events are occurrences, and DEBUG keeps their fmt close-lines and
//!   delta floods out of the default `info` log while the layer —
//!   target-filtered, not level-filtered — still sees all of them.
//! * **Episodes.** A span carrying the field `trace.episode = true`
//!   opens a trace (episode) whether or not it has an ambient parent,
//!   with `trace.conversation` naming its conversation. Child spans
//!   parent to the nearest tracked ancestor; a trace-target span with
//!   no tracked ancestor opens its own episode named by
//!   `trace.episode_name` or its span name. Fields starting `trace.`
//!   are layer instructions and are never stored as attributes. A
//!   non-empty string field `error` makes the span `error` with that
//!   message (and is not stored as an attribute).
//! * **Events.** A trace-target event becomes a finished one-shot span
//!   under its parent span's episode, or a one-shot episode of its own
//!   (`trace.episode_name`, defaulting to the event name) when it has
//!   none. Events marked `trace.live_only = true` (the `model.delta`
//!   fragments) are fanned out live only, never persisted.
//! * **Ids.** The layer mints trace ids (32 hex) and span ids (16 hex)
//!   and passes them to the store, so a row carries exactly the ids
//!   its live frames name. Parentage across `tokio::spawn` and the
//!   hub's `select!` loop is by cloning the `tracing::Span` handle
//!   into the spawned/instrumented future — the narrow explicit token
//!   the ambient context cannot carry there — or by `parent: &span`
//!   on an event/span macro for synchronous sites.
//! * **Subscriber.** Production composes fmt + this layer once in
//!   `bot::run` (`try_init`, one bot per process by design). Tests
//!   scope their own layer with `tracing::subscriber::with_default`
//!   around synchronous span emission — the layer is an ordinary
//!   value, constructed per test over a `Traces` and a
//!   [`TraceWatchers`]; async code under test simply runs unlayered
//!   (spans are no-ops without a subscriber that wants them), and no
//!   global install is needed or wanted in tests.
//!
//! An episode is one unit of the bot's life with spans inside it: a
//! `turn` (its `model.call`/`tool.call` spans, instrumented by the
//! [`SpanModel`]/[`SpanTools`] adapters at the seams core calls
//! through — the minimal wrappers that remain, because core knows
//! nothing of traces and the spans must wrap each call it makes), a
//! `wake` (a judge decision), an `intake` (one hub batch: its
//! `arrival`s, the `batch` span, steer), an `ingress` (one bus
//! delivery's record → hand-over → ack → settle), a `timer`/
//! `routine`/`command` firing, a `task` (started → settled → parent
//! woken). Every span persists as a row for replay and fans out live
//! to `/trace` watchers from the layer's writer task, one
//! instrumentation point with two sinks. Streamed model deltas are
//! the live-only exception (see above).
//!
//! Content, then, deliberately — outputs only, never requests: a
//! `model.call` span carries the reasoning the model produced and
//! its reply (answer text, calls by id and name; their arguments are
//! the `tool.call` span's `tool.args` beside `tool.result`). A
//! `tool.call` span carries its arguments and the result the host
//! returned, as the driver saw it. Results from the toolserver leg
//! are already masked at its choke point, upstream of this writer,
//! and nothing here unmasks or bypasses that; results from this
//! process's own tools (memory, wake/routine, tasks, actions) are
//! unmasked and streamed as returned — deliberately, per the
//! stream-the-turn decision: behind the `/trace` bearer token and
//! pruned by dreaming with the rest. Content attributes are stored
//! and streamed whole, uncapped: this is a bearer-gated debug stream
//! on a local endpoint, and dreaming's window prune of trace/span
//! rows is the retention bound, not a per-field cut. What a wake was
//! *for* (its note) is the turn's input, not its trace; the `wake`
//! episode for a judge-declined batch carries only that it happened
//! and where. The endpoint is the live publish target and the store
//! is its replay memory: layer and endpoint are one process, so a
//! watcher registered on connect receives every frame the writer
//! persists from then on, with no polling and no bus in between.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime as ChronoDateTime, SecondsFormat, Utc};
use rig_core::completion::CompletionRequest;
use rig_core::completion::message::AssistantContent;
use serde_json::{Map as JsonMap, Value};
use surrealdb::types::{Datetime, Object, RecordId};
use tokio::sync::mpsc;
use tracing::Instrument;
use tracing_core::field::{Field, Visit};
use tracing_core::span::{Attributes, Id as SpanId, Record};
use tracing_core::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;
use tsukuyomi_core::{Delta, Model, ModelReply, Result, Sink, ToolDef, ToolHost};
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::trace::Traces;

/// The target every trace span and event is emitted under, and the
/// only target [`TraceLayer`] admits.
pub const TRACE_TARGET: &str = "tsukuyomi::trace";

/// Whether `target` is a trace target: exactly [`TRACE_TARGET`] or below
/// it. A bare `starts_with` would also admit this module's own default
/// target (`tsukuyomi::tracing`), letting the layer's own diagnostics
/// recurse into it.
fn traced_target(target: &str) -> bool {
    target == TRACE_TARGET || target.starts_with("tsukuyomi::trace::")
}

/// How many span writes may queue behind a slow store before new ones are
/// dropped rather than growing memory without bound. A trace feed is a
/// debugging aid; losing spans past this is the honest failure, and it is
/// said in the log when it happens.
const QUEUE: usize = 256;

/// The live watchers: `/trace` connections registered here receive every
/// frame the writer task persists, as it persists it, plus the live-only
/// `model.delta` fragments as they stream. Registration is the endpoint's
/// (see `platforms::trace`); publishing is this module's, from the writer
/// task for persisted frames and from `SpanModel`'s sink for deltas —
/// never from a turn's own path blocking on a reader.
///
/// The drop policy, per watcher: each watcher has a bounded queue
/// ([`WATCHER_QUEUE`] frames). A `model.delta` frame that finds a full
/// queue is dropped for that watcher only — deltas are live colour, and
/// the finished `model.call` span carries the whole call at its end. A
/// structural frame (`trace.*`/`span.*`) that finds a full queue costs
/// the watcher its registration: a reader that far behind is not
/// restarting from a stale boundary here, it reconnects and replays.
/// Either way the writer and the turn never wait.
pub struct TraceWatchers {
    inner: Mutex<WatchersInner>,
}

struct WatchersInner {
    next: u64,
    senders: HashMap<u64, mpsc::Sender<LiveFrame>>,
}

/// How many live frames one `/trace` watcher may queue before the drop
/// policy in [`TraceWatchers`] applies to it.
pub const WATCHER_QUEUE: usize = 256;

/// One live frame: the event kind (`span.started`, `model.delta`, …) and
/// its body, the same JSON object the SSE frame carries minus the
/// per-connection `type`/`sequence_number` the endpoint adds.
#[derive(Debug, Clone)]
pub struct LiveFrame {
    pub kind: String,
    pub body: Value,
}

impl TraceWatchers {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(WatchersInner {
                next: 0,
                senders: HashMap::new(),
            }),
        }
    }

    /// Register one watcher; the id unregisters it (see
    /// [`TraceWatchers::unregister`]).
    pub fn register(&self) -> (u64, mpsc::Receiver<LiveFrame>) {
        let (tx, rx) = mpsc::channel(WATCHER_QUEUE);
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let id = inner.next;
        inner.next += 1;
        inner.senders.insert(id, tx);
        (id, rx)
    }

    pub fn unregister(&self, id: u64) {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .senders
            .remove(&id);
    }

    /// How many watchers are registered (what a test can pin).
    pub fn watchers(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .senders
            .len()
    }

    /// Fan one frame out to every watcher, never blocking: `try_send`
    /// only, with the drop policy in the module docs above.
    pub fn fanout(&self, kind: &str, body: Value) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let droppable = kind == "model.delta";
        let mut gone: Vec<u64> = Vec::new();
        for (id, tx) in inner.senders.iter() {
            match tx.try_send(LiveFrame {
                kind: kind.to_string(),
                body: body.clone(),
            }) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    if !droppable {
                        gone.push(*id);
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => gone.push(*id),
            }
        }
        for id in gone {
            inner.senders.remove(&id);
            tracing::debug!(target: "tsukuyomi::layer", watcher = id, "a slow /trace watcher was unregistered: its queue is full");
        }
    }
}

impl Default for TraceWatchers {
    fn default() -> Self {
        Self::new()
    }
}

/// A span/trace `attributes` object as the JSON a frame carries.
pub(crate) fn attributes_value(attributes: &Object) -> Value {
    serde_json::to_value(attributes.clone()).unwrap_or_else(|_| serde_json::json!({}))
}

/// A record id as the frames name it (`trace:<ulid>`): the types crate's
/// `RecordId` has no `Display`, so render table + key the way the store's
/// string ids spell it.
fn record_text(record: &surrealdb::types::RecordId) -> String {
    match &record.key {
        surrealdb::types::RecordIdKey::String(key) => format!("{}:{key}", record.table),
        other => format!("{}:{other:?}", record.table),
    }
}

fn status_text(status: SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Unset => "unset",
    }
}

fn rfc3339(at: ChronoDateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// The inner `trace` object of a `trace.created`/`trace.finished` frame,
/// built one way for the writer's live publish and the endpoint's replay
/// (`platforms::trace`), so the two renderings cannot disagree.
pub(crate) fn trace_body_json(
    id: &str,
    name: &str,
    conversation: Option<&str>,
    status: SpanStatus,
    attributes: &Value,
    started_at: ChronoDateTime<Utc>,
    ended_at: Option<ChronoDateTime<Utc>>,
) -> Value {
    serde_json::json!({
        "id": id,
        "name": name,
        "conversation": conversation,
        "status": status_text(status),
        "attributes": attributes.clone(),
        "started_at": rfc3339(started_at),
        "ended_at": ended_at.map(rfc3339),
    })
}

/// The inner `span` object of a `span.started`/`span.finished` frame; see
/// [`trace_body_json`].
pub(crate) fn span_body_json(
    span_id: &str,
    name: &str,
    parent_id: Option<&str>,
    status: SpanStatus,
    error: Option<&str>,
    attributes: &Value,
    started_at: ChronoDateTime<Utc>,
    ended_at: Option<ChronoDateTime<Utc>>,
) -> Value {
    serde_json::json!({
        "id": span_id,
        "name": name,
        "parent_id": parent_id,
        "status": status_text(status),
        "error": error,
        "attributes": attributes.clone(),
        "started_at": rfc3339(started_at),
        "ended_at": ended_at.map(rfc3339),
    })
}

/// `over` merged onto `base`, later keys winning: how a span's creation
/// attributes and its finishing attributes read as one on the frame.
fn merged_json(base: &Value, over: &Value) -> Value {
    let (Some(base), Some(over)) = (base.as_object(), over.as_object()) else {
        return over.clone();
    };
    let mut out = base.clone();
    out.extend(over.iter().map(|(k, v)| (k.clone(), v.clone())));
    Value::Object(out)
}

/// Streamed reasoning fragments, in the order they arrived, kept whole:
/// a trace stores content uncapped (see the module docs), so this
/// aggregates without bound — the memory bound a cap would have given
/// is traded away deliberately; dreaming's window prune is the
/// retention bound, not a per-field cut.
#[derive(Default)]
struct ReasoningCatch {
    kept: String,
}

impl ReasoningCatch {
    fn push(&mut self, text: &str) {
        self.kept.push_str(text);
    }

    /// The fragments as one text; `None` when nothing streamed.
    fn finish(&self) -> Option<String> {
        if self.kept.is_empty() {
            return None;
        }
        Some(self.kept.clone())
    }
}

/// The reply as a reader reads it: the answer text — the content's text
/// blocks concatenated — then the calls it made, by id and name. Their
/// arguments are not repeated here; the `tool.call` spans carry them.
///
/// The text comes from `content`, not the head: rig's `head()` is
/// origin-and-stop with empty content, so `head.text()` is always `""`
/// and every real provider reply recorded an empty `model.reply`
/// (only the call list survived). `turn.answer` stayed correct because
/// it is projected from the run's final response, not this span.
fn reply_text(reply: &ModelReply) -> String {
    let mut text = AssistantContent::concat_text(&reply.content);
    let calls: Vec<String> = reply
        .content
        .iter()
        .filter_map(|part| part.as_tool_call())
        .map(|call| format!("{} {}", call.id, call.function.name))
        .collect();
    if !calls.is_empty() {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&format!("[tool calls: {}]", calls.join(", ")));
    }
    text
}

/// The reasoning a reply holds, its blocks concatenated in order: the
/// source when nothing streamed (a complete call, or a stream whose
/// fragments carried no reasoning).
fn reasoning_text(reply: &ModelReply) -> String {
    reply
        .content
        .iter()
        .filter_map(|part| match part {
            AssistantContent::Reasoning(reasoning) => Some(reasoning.text.as_str()),
            _ => None,
        })
        .collect()
}

/// Tracer ids, minted by the layer: a process-seeded counter as hex
/// (32 for a trace, 16 for a span). Uniqueness within the process is
/// what the ids are for — the record key is a ULID of its own,
/// time-ordered for the tail cursor — and one bot process owns a store.
fn mint_hex(chars: usize) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static SEED: OnceLock<u64> = OnceLock::new();
    let seed = *SEED.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        nanos ^ (std::process::id() as u64).rotate_left(32)
    });
    let mut out = String::with_capacity(chars);
    while out.len() < chars {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed).wrapping_add(seed);
        out.push_str(&format!("{n:016x}"));
    }
    out.truncate(chars);
    out
}

/// A span/trace attribute map as the store's `Object`.
fn object_of(attrs: &Value) -> Object {
    // A manual walk, not serde: deserializing JSON into a surreal
    // `Object` fails in this version, and `unwrap_or_default` then
    // silently emptied every span's stored attributes — live frames
    // carried them, replay (the store) did not.
    let mut out = Object::new();
    if let Some(map) = attrs.as_object() {
        for (key, value) in map {
            out.insert(key.clone(), json_value(value));
        }
    }
    out
}

/// One JSON value as a SurrealDB value, for `object_of`.
fn json_value(value: &Value) -> surrealdb::types::Value {
    use surrealdb::types::{Array, Number, Value as SurrealValue};
    match value {
        Value::Null => SurrealValue::Null,
        Value::Bool(b) => SurrealValue::Bool(*b),
        Value::Number(n) => SurrealValue::Number(
            if let Some(i) = n.as_i64() {
                Number::Int(i)
            } else if let Some(u) = n.as_u64() {
                Number::U64(u)
            } else {
                Number::Float(n.as_f64().unwrap_or(0.0))
            },
        ),
        Value::String(s) => SurrealValue::String(s.clone()),
        Value::Array(items) => SurrealValue::Array(Array::from(
            items.iter().map(json_value).collect::<Vec<_>>(),
        )),
        Value::Object(_) => SurrealValue::Object(object_of(value)),
    }
}

/// Split a captured field map into (status, error, stored attributes):
/// a non-empty string `error` field is the span's error (not stored);
/// `trace.*` fields are layer instructions (not stored).
fn split_error(attrs: &mut JsonMap<String, Value>) -> (SpanStatus, Option<String>) {
    let error = attrs
        .get("error")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string);
    attrs.remove("error");
    attrs.retain(|key, _| !key.starts_with("trace."));
    if error.is_some() {
        (SpanStatus::Error, error)
    } else {
        (SpanStatus::Ok, None)
    }
}

/// One write for the layer's background task: an episode begun, a span
/// opened or closed, a finished occurrence, or a one-shot episode.
/// Ordered by the channel; the task is the only writer. Every item
/// carries the layer-minted hex ids, so no reply is ever waited on.
enum LayerWrite {
    Begin {
        trace_id: String,
        root_span_id: String,
        name: String,
        conversation: Option<String>,
        attributes: Value,
        start: ChronoDateTime<Utc>,
    },
    SpanStart {
        trace_id: String,
        span_id: String,
        parent: Option<String>,
        name: String,
        attributes: Value,
        start: ChronoDateTime<Utc>,
    },
    SpanFinish {
        trace_id: String,
        span_id: String,
        status: SpanStatus,
        error: Option<String>,
        attributes: Value,
    },
    EventSpan {
        trace_id: String,
        span_id: String,
        parent: String,
        name: String,
        status: SpanStatus,
        error: Option<String>,
        attributes: Value,
        start: ChronoDateTime<Utc>,
    },
    EpisodeEvent {
        trace_id: String,
        root_span_id: String,
        span_id: String,
        episode: String,
        conversation: Option<String>,
        span_name: String,
        status: SpanStatus,
        error: Option<String>,
        attributes: Value,
        start: ChronoDateTime<Utc>,
    },
}

/// What the writer remembers about an open trace, to publish its
/// frames live and resolve its root span. Removed at trace finish.
struct TraceMeta {
    record: RecordId,
    root_record: RecordId,
    root_span_id: String,
    name: String,
    conversation: Option<String>,
    started: ChronoDateTime<Utc>,
    attributes: Value,
}

/// What the writer remembers about an open span. Removed when it closes.
struct SpanMeta {
    trace_id: String,
    parent: Option<String>,
    name: String,
    started: ChronoDateTime<Utc>,
    attributes: Value,
}

fn publish(watchers: &Option<Arc<TraceWatchers>>, kind: &str, body: Value) {
    if let Some(watchers) = watchers {
        watchers.fanout(kind, body);
    }
}

/// The layer's background writer: every persisted frame, in order, on
/// its own task — row first, then the same frame fanned out live to
/// `/trace` watchers. `Traces` itself is the store client; this is
/// only its queue. A failed write is logged once per streak and
/// publishes nothing: live frames never claim a row that is not there.
async fn write_loop(
    traces: Traces,
    mut rx: mpsc::Receiver<LayerWrite>,
    watchers: Option<Arc<TraceWatchers>>,
) {
    let mut complained = false;
    let mut trace_metas: HashMap<String, TraceMeta> = HashMap::new();
    let mut span_metas: HashMap<String, SpanMeta> = HashMap::new();
    let mut span_records: HashMap<String, RecordId> = HashMap::new();
    while let Some(write) = rx.recv().await {
        let mut failure: Option<Result<()>> = None;
        match write {
            LayerWrite::Begin {
                trace_id,
                root_span_id,
                name,
                conversation,
                attributes,
                start,
            } => {
                let made = traces
                    .begin(
                        &name,
                        conversation.as_deref(),
                        object_of(&attributes),
                        &trace_id,
                        &root_span_id,
                    )
                    .await;
                match made {
                    Ok((trace_rec, root_rec, _)) => {
                        span_records.insert(root_span_id.clone(), root_rec.clone());
                        trace_metas.insert(
                            trace_id.clone(),
                            TraceMeta {
                                record: trace_rec.clone(),
                                root_record: root_rec,
                                root_span_id: root_span_id.clone(),
                                name: name.clone(),
                                conversation: conversation.clone(),
                                started: start,
                                attributes: attributes.clone(),
                            },
                        );
                        publish(
                            &watchers,
                            "trace.created",
                            serde_json::json!({
                                "trace_id": trace_id.clone(),
                                "trace": trace_body_json(
                                    &record_text(&trace_rec), &name, conversation.as_deref(),
                                    SpanStatus::Unset, &attributes, start, None,
                                ),
                            }),
                        );
                        // The root row exists (`begin` made it): register
                        // its meta so its close finishes row and trace,
                        // and publish its start like any span's.
                        span_metas.insert(
                            root_span_id.clone(),
                            SpanMeta {
                                trace_id: trace_id.clone(),
                                parent: None,
                                name: name.clone(),
                                started: start,
                                attributes: attributes.clone(),
                            },
                        );
                        publish(
                            &watchers,
                            "span.started",
                            serde_json::json!({
                                "trace_id": trace_id.clone(),
                                "span_id": root_span_id.clone(),
                                "span": span_body_json(&root_span_id, &name, None,
                                    SpanStatus::Unset, None, &attributes, start, None),
                            }),
                        );
                    }
                    Err(error) => failure = Some(Err(error)),
                }
            }
            LayerWrite::SpanStart {
                trace_id,
                span_id,
                parent,
                name,
                attributes,
                start,
            } => {
                let Some(meta) = trace_metas.get(&trace_id) else {
                    continue;
                };
                let parent_record = match &parent {
                    Some(hex) => span_records.get(hex).cloned(),
                    None => Some(meta.root_record.clone()),
                };
                let made = traces
                    .span(
                        &meta.record,
                        parent_record,
                        None,
                        &name,
                        SpanStatus::Unset,
                        None,
                        object_of(&attributes),
                        Datetime::from(start),
                        &span_id,
                    )
                    .await;
                match made {
                    Ok((record, _)) => {
                        span_records.insert(span_id.clone(), record);
                        span_metas.insert(
                            span_id.clone(),
                            SpanMeta {
                                trace_id: trace_id.clone(),
                                parent: parent.clone(),
                                name: name.clone(),
                                started: start,
                                attributes: attributes.clone(),
                            },
                        );
                        publish(
                            &watchers,
                            "span.started",
                            serde_json::json!({
                                "trace_id": trace_id.clone(),
                                "span_id": span_id.clone(),
                                "span": span_body_json(&span_id, &name, parent.as_deref(), SpanStatus::Unset, None, &attributes, start, None),
                            }),
                        );
                    }
                    Err(error) => failure = Some(Err(error)),
                }
            }
            LayerWrite::SpanFinish {
                trace_id,
                span_id,
                status,
                error,
                attributes,
            } => {
                let key = span_id.clone();
                let meta = span_metas.remove(&key);
                let Some(meta) = meta else {
                    continue;
                };
                let Some(record) = span_records.get(&key).cloned() else {
                    continue;
                };
                failure = Some(
                    traces
                        .finish_span(&record, status, error.clone(), object_of(&attributes))
                        .await,
                );
                if failure.as_ref().is_some_and(|r| r.is_ok()) {
                    let attrs = merged_json(&meta.attributes, &attributes);
                    publish(
                        &watchers,
                        "span.finished",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "span_id": span_id.clone(),
                            "span": span_body_json(&span_id, &meta.name, meta.parent.as_deref(), status, error.as_deref(), &attrs, meta.started, Some(Utc::now())),
                        }),
                    );
                    span_records.remove(&key);
                    // The root span closing finishes its trace.
                    let is_root = trace_metas
                        .get(&trace_id)
                        .is_some_and(|trace| trace.root_span_id == span_id);
                    if is_root {
                        let trace_meta = trace_metas.remove(&trace_id);
                        if let Some(trace_meta) = trace_meta {
                            let trace_attrs = merged_json(&trace_meta.attributes, &attributes);
                            failure = Some(
                                traces
                                    .finish(&trace_meta.record, status, object_of(&trace_attrs))
                                    .await,
                            );
                            if failure.as_ref().is_some_and(|r| r.is_ok()) {
                                publish(
                                    &watchers,
                                    if status == SpanStatus::Error {
                                        "trace.failed"
                                    } else {
                                        "trace.finished"
                                    },
                                    serde_json::json!({
                                        "trace_id": trace_id,
                                        "trace": trace_body_json(&record_text(&trace_meta.record), &trace_meta.name, trace_meta.conversation.as_deref(), status, &trace_attrs, trace_meta.started, Some(Utc::now())),
                                    }),
                                );
                            }
                        }
                    }
                }
            }
            LayerWrite::EventSpan {
                trace_id,
                span_id,
                parent,
                name,
                status,
                error,
                attributes,
                start,
            } => {
                let Some(meta) = trace_metas.get(&trace_id) else {
                    continue;
                };
                let Some(parent_record) = span_records.get(&parent).cloned() else {
                    continue;
                };
                failure = Some(async {
                    let (record, _) = traces
                        .span(
                            &meta.record,
                            Some(parent_record),
                            None,
                            &name,
                            status,
                            error.clone(),
                            object_of(&attributes),
                            Datetime::from(start),
                            &span_id,
                        )
                        .await?;
                    publish(
                        &watchers,
                        "span.started",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "span_id": span_id.clone(),
                            "span": span_body_json(&span_id, &name, Some(&parent), SpanStatus::Unset, None, &attributes, start, None),
                        }),
                    );
                    traces.finish_span(&record, status, error.clone(), Object::new()).await?;
                    publish(
                        &watchers,
                        "span.finished",
                        serde_json::json!({
                            "trace_id": trace_id,
                            "span_id": span_id.clone(),
                            "span": span_body_json(&span_id, &name, Some(&parent), status, error.as_deref(), &attributes, start, Some(Utc::now())),
                        }),
                    );
                    Ok(())
                }.await);
            }
            LayerWrite::EpisodeEvent {
                trace_id,
                root_span_id,
                span_id,
                episode,
                conversation,
                span_name,
                status,
                error,
                attributes,
                start,
            } => {
                failure = Some(async {
                    let (trace_rec, root_rec, _) = traces
                        .begin(&episode, conversation.as_deref(), Object::new(), &trace_id, &root_span_id)
                        .await?;
                    let episode_started = Utc::now();
                    let empty = serde_json::json!({});
                    publish(
                        &watchers,
                        "trace.created",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "trace": trace_body_json(&record_text(&trace_rec), &episode, conversation.as_deref(), SpanStatus::Unset, &empty, episode_started, None),
                        }),
                    );
                    publish(
                        &watchers,
                        "span.started",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "span_id": root_span_id.clone(),
                            "span": span_body_json(&root_span_id, &episode, None, SpanStatus::Unset, None, &empty, episode_started, None),
                        }),
                    );
                    let (record, _) = traces
                        .span(
                            &trace_rec,
                            Some(root_rec.clone()),
                            None,
                            &span_name,
                            status,
                            error.clone(),
                            object_of(&attributes),
                            Datetime::from(start),
                            &span_id,
                        )
                        .await?;
                    publish(
                        &watchers,
                        "span.started",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "span_id": span_id.clone(),
                            "span": span_body_json(&span_id, &span_name, Some(&root_span_id), SpanStatus::Unset, None, &attributes, start, None),
                        }),
                    );
                    traces.finish_span(&record, status, error.clone(), Object::new()).await?;
                    publish(
                        &watchers,
                        "span.finished",
                        serde_json::json!({
                            "trace_id": trace_id,
                            "span_id": span_id,
                            "span": span_body_json(&span_id, &span_name, Some(&root_span_id), status, error.as_deref(), &attributes, start, Some(Utc::now())),
                        }),
                    );
                    traces.finish_span(&root_rec, status, error.clone(), Object::new()).await?;
                    publish(
                        &watchers,
                        "span.finished",
                        serde_json::json!({
                            "trace_id": trace_id.clone(),
                            "span_id": root_span_id.clone(),
                            "span": span_body_json(&root_span_id, &episode, None, status, error.as_deref(), &empty, episode_started, Some(Utc::now())),
                        }),
                    );
                    traces.finish(&trace_rec, status, Object::new()).await?;
                    publish(
                        &watchers,
                        if status == SpanStatus::Error { "trace.failed" } else { "trace.finished" },
                        serde_json::json!({
                            "trace_id": trace_id,
                            "trace": trace_body_json(&record_text(&trace_rec), &episode, conversation.as_deref(), status, &empty, episode_started, Some(Utc::now())),
                        }),
                    );
                    Ok(())
                }.await);
            }
        }
        if let Some(result) = failure {
            if let Err(error) = result {
                if !complained {
                    complained = true;
                    tracing::warn!(target: "tsukuyomi::layer", %error, "trace writes are failing; spans are being lost");
                }
            } else if complained {
                complained = false;
                tracing::info!(target: "tsukuyomi::layer", "trace writes recovered");
            }
        }
    }
}

/// Captured span/event fields as JSON, by value kind: numbers and
/// booleans stay typed; everything else (`%`/`?` sigils) arrives as
/// debug text, which for `Display` values is their display string.
struct FieldCapture<'a>(&'a mut JsonMap<String, Value>);

impl Visit for FieldCapture<'_> {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_string(), Value::from(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_string(), Value::from(value));
    }
    fn record_i128(&mut self, field: &Field, value: i128) {
        self.0
            .insert(field.name().to_string(), Value::from(value.to_string()));
    }
    fn record_u128(&mut self, field: &Field, value: u128) {
        self.0
            .insert(field.name().to_string(), Value::from(value.to_string()));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().to_string(), Value::from(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), Value::from(value));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), Value::from(value));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), Value::from(format!("{value:?}")));
    }
}

/// One tracked span's layer state, kept in the span's extensions:
/// its minted ids, whether it opens an episode, and every field
/// captured so far (creation attributes plus later `record`s).
struct SpanState {
    trace_id: String,
    span_id: String,
    name: String,
    root: bool,
    fields: Mutex<JsonMap<String, Value>>,
}

impl SpanState {
    fn snapshot(&self) -> JsonMap<String, Value> {
        self.fields
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

/// The nearest tracked ancestor state at or above `span`, as
/// `(trace_id, span_id)`: the parentage a child span or an event
/// attaches under.
fn tracked_at_or_above<S>(
    mut span: Option<tracing_subscriber::registry::SpanRef<'_, S>>,
) -> Option<(String, String, String, String)>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    // (trace_id, nearest tracked span_id, its name, its episode's name):
    // the nearest tracked ancestor parents the new span/event, and the
    // root tracked ancestor names the episode — both ride the frame so
    // a viewer (the web UI trace tab) can fold deltas standalone,
    // without a store lookup.
    let mut found: Option<(String, String, String, String)> = None;
    while let Some(current) = span {
        if let Some(state) = current.extensions().get::<SpanState>() {
            match &mut found {
                // The nearest tracked ancestor: ids and name stay his.
                None => {
                    found = Some((
                        state.trace_id.clone(),
                        state.span_id.clone(),
                        state.name.clone(),
                        state.name.clone(),
                    ));
                }
                // Higher tracked ancestors only name the episode.
                Some(f) if state.root => {
                    f.3 = state.name.clone();
                }
                Some(_) => {}
            }
            if state.root {
                break;
            }
        }
        span = current.parent();
    }
    found
}

/// The trace layer: turns `tsukuyomi::trace`-target spans and events
/// into persisted span rows plus live `/trace` frames, from its own
/// writer task (see the module docs for the contract). Constructed
/// inside a tokio runtime (it spawns the writer); cloneable, so
/// production installs one globally in `bot::run` and tests scope one
/// with `tracing::subscriber::with_default`.
#[derive(Clone)]
pub struct TraceLayer {
    tx: mpsc::Sender<LayerWrite>,
    watchers: Arc<TraceWatchers>,
}

impl TraceLayer {
    pub fn new(traces: Traces, watchers: Arc<TraceWatchers>) -> Self {
        let (tx, rx) = mpsc::channel(QUEUE);
        tokio::spawn(write_loop(traces, rx, Some(Arc::clone(&watchers))));
        Self { tx, watchers }
    }

    fn send(&self, write: LayerWrite) {
        // Non-blocking on purpose: tracing callbacks run on the
        // instrumented code's thread, and a full queue drops the
        // frame with one log line, never a stall on the turn.
        if self.tx.try_send(write).is_err() {
            tracing::debug!(target: "tsukuyomi::layer", "a trace write was dropped: the queue is full or the writer ended");
        }
    }
}

impl<S> Layer<S> for TraceLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn enabled(&self, _metadata: &tracing_core::Metadata<'_>, _ctx: Context<'_, S>) -> bool {
        // Always true, deliberately (see module docs): filtering is by
        // target inside the callbacks, so other layers sharing this
        // subscriber keep their own interest decisions.
        true
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &SpanId, ctx: Context<'_, S>) {
        let md = attrs.metadata();
        if !traced_target(md.target()) {
            return;
        }
        let mut fields = JsonMap::new();
        attrs.record(&mut FieldCapture(&mut fields));
        let episode = fields.get("trace.episode").and_then(Value::as_bool) == Some(true);
        let conversation = fields
            .get("trace.conversation")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string);
        let ancestor = ctx
            .span(id)
            .and_then(|span| tracked_at_or_above(span.parent()));
        let (trace_id, parent, root) = if episode {
            (mint_hex(32), None, true)
        } else if let Some((trace_id, span_id, _, _)) = ancestor {
            (trace_id, Some(span_id), false)
        } else {
            // No tracked ancestor: this span opens its own episode.
            (mint_hex(32), None, true)
        };
        let span_id = mint_hex(16);
        let name = md.name().to_string();
        let episode_name = fields
            .remove("trace.episode_name")
            .and_then(|v| v.as_str().map(str::to_string))
            .unwrap_or_else(|| name.clone());
        if root {
            self.send(LayerWrite::Begin {
                trace_id: trace_id.clone(),
                root_span_id: span_id.clone(),
                name: episode_name,
                conversation: conversation.clone(),
                attributes: {
                    let mut attrs = fields.clone();
                    attrs.retain(|key, _| !key.starts_with("trace."));
                    Value::Object(attrs)
                },
                start: Utc::now(),
            });
        } else {
            // No SpanStart for the root: `begin` already creates its
            // row (and `span_id` is unique), so a second insert would
            // fail and leave the root without writer meta — its close
            // and the trace's would never publish.
            self.send(LayerWrite::SpanStart {
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                parent,
                name: name.clone(),
                attributes: {
                    let mut attrs = fields.clone();
                    attrs.retain(|key, _| !key.starts_with("trace."));
                    Value::Object(attrs)
                },
                start: Utc::now(),
            });
        }
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(SpanState {
                trace_id,
                span_id,
                name: name.clone(),
                root,
                fields: Mutex::new(fields),
            });
        }
    }

    fn on_record(&self, span: &SpanId, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(span_ref) = ctx.span(span) else {
            return;
        };
        let extensions = span_ref.extensions();
        let Some(state) = extensions.get::<SpanState>() else {
            return;
        };
        let mut fields = state.fields.lock().unwrap_or_else(|p| p.into_inner());
        values.record(&mut FieldCapture(&mut fields));
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let md = event.metadata();
        if !traced_target(md.target()) {
            return;
        }
        let mut fields = JsonMap::new();
        event.record(&mut FieldCapture(&mut fields));
        let event_span = ctx.event_span(event);
        let tracked = tracked_at_or_above(event_span);
        if fields.get("trace.live_only").and_then(Value::as_bool) == Some(true) {
            // Live only (model deltas): fan out under the carrying
            // span, persist nothing.
            if let Some((trace_id, span_id, span_name, episode_name)) = tracked {
                let mut delta = serde_json::Map::new();
                for (key, value) in &fields {
                    if let Some(stripped) = key.strip_prefix("delta.") {
                        delta.insert(stripped.to_string(), value.clone());
                    }
                }
                self.watchers.fanout(
                    "model.delta",
                    serde_json::json!({
                        "trace_id": trace_id,
                        "span_id": span_id,
                        "span_name": span_name,
                        "episode_name": episode_name,
                        "delta": Value::Object(delta),
                    }),
                );
            }
            return;
        }
        let name = md.name().to_string();
        let conversation = fields
            .get("trace.conversation")
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .map(str::to_string);
        let episode_name = fields
            .get("trace.episode_name")
            .and_then(Value::as_str)
            .map(str::to_string);
        let (status, error) = split_error(&mut fields);
        let attributes = Value::Object(fields);
        let start = Utc::now();
        match tracked {
            Some((trace_id, parent, _, _)) => {
                self.send(LayerWrite::EventSpan {
                    trace_id,
                    span_id: mint_hex(16),
                    parent,
                    name,
                    status,
                    error,
                    attributes,
                    start,
                });
            }
            None => {
                let episode = episode_name.unwrap_or_else(|| "trace".to_string());
                self.send(LayerWrite::EpisodeEvent {
                    trace_id: mint_hex(32),
                    root_span_id: mint_hex(16),
                    span_id: mint_hex(16),
                    episode,
                    conversation,
                    span_name: name,
                    status,
                    error,
                    attributes,
                    start,
                });
            }
        }
    }

    fn on_close(&self, id: SpanId, ctx: Context<'_, S>) {
        let Some(span_ref) = ctx.span(&id) else {
            return;
        };
        let extensions = span_ref.extensions();
        let Some(state) = extensions.get::<SpanState>() else {
            return;
        };
        let (trace_id, span_id, mut fields) = (
            state.trace_id.clone(),
            state.span_id.clone(),
            state.snapshot(),
        );
        let (status, error) = split_error(&mut fields);
        self.send(LayerWrite::SpanFinish {
            trace_id,
            span_id,
            status,
            error,
            attributes: Value::Object(fields),
        });
    }
}

/// The model, adapted at the seam core calls through: each call a
/// `model.call` span (DEBUG, trace target) instrumenting the inner
/// call, recording its outputs — usage, `model.reply`, and
/// `model.reasoning` — when it settles. Outputs only, never the
/// request. This wrapper remains, minimal, because the loop
/// (`tsukuyomi-core`) knows nothing of traces and a span must wrap
/// each call it makes; everything past this seam is the layer's.
pub struct SpanModel {
    inner: Arc<dyn Model>,
}

impl SpanModel {
    pub fn new(inner: Arc<dyn Model>) -> Self {
        Self { inner }
    }
}

/// Record a settled call's outputs on its span. `streamed_reasoning`
/// is the reasoning the stream produced, aggregated whole; `None` on
/// a complete call (or a stream that produced none), where the
/// reply's own reasoning blocks are the source instead.
fn record_model_outcome(
    span: &tracing::Span,
    started: Instant,
    outcome: &Result<ModelReply>,
    streamed_reasoning: Option<String>,
) {
    span.record("model.ms", &(started.elapsed().as_millis() as i64));
    match outcome {
        Ok(reply) => {
            span.record(
                "model.tokens.in",
                &i64::try_from(reply.usage.input_tokens.unwrap_or_default()).unwrap_or(i64::MAX),
            );
            span.record(
                "model.tokens.out",
                &i64::try_from(reply.usage.output_tokens.unwrap_or_default()).unwrap_or(i64::MAX),
            );
            span.record("model.reply", &reply_text(reply));
            let reasoning = streamed_reasoning.unwrap_or_else(|| reasoning_text(reply));
            if !reasoning.is_empty() {
                span.record("model.reasoning", &reasoning);
            }
        }
        Err(why) => {
            span.record("error", &why.to_string());
        }
    }
}

#[async_trait]
impl Model for SpanModel {
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply> {
        let span = tracing::debug_span!(target: TRACE_TARGET, "model.call", model.ms = tracing::field::Empty, model.tokens.in = tracing::field::Empty, model.tokens.out = tracing::field::Empty, model.reply = tracing::field::Empty, model.reasoning = tracing::field::Empty, error = tracing::field::Empty);
        let started = Instant::now();
        let outcome = async { self.inner.complete(request).await }
            .instrument(span.clone())
            .await;
        record_model_outcome(&span, started, &outcome, None);
        outcome
    }

    async fn stream(&self, request: CompletionRequest, deltas: Sink<'_>) -> Result<ModelReply> {
        let span = tracing::debug_span!(target: TRACE_TARGET, "model.call", model.ms = tracing::field::Empty, model.tokens.in = tracing::field::Empty, model.tokens.out = tracing::field::Empty, model.reply = tracing::field::Empty, model.reasoning = tracing::field::Empty, error = tracing::field::Empty);
        let started = Instant::now();
        // The reasoning, aggregated from the fragments as they stream
        // (in order, whole) while every fragment still reaches the
        // caller's sink untouched: a stream keeps reasoning the
        // settled reply may not. Each fragment is also emitted as a
        // live-only `model.delta` event under this span, before it
        // reaches the caller's sink — which still gets every fragment
        // untouched, in order, whatever the watchers do (a full
        // watcher queue drops the delta, never blocks this sink; see
        // `TraceWatchers`). `complete()` produces no deltas.
        let caught_reasoning = Arc::new(Mutex::new(ReasoningCatch::default()));
        let into_catch = Arc::clone(&caught_reasoning);
        let sink = |delta: Delta| {
            match &delta {
                Delta::Text(text) => {
                    tracing::event!(name: "model.delta", target: TRACE_TARGET, tracing::Level::DEBUG, trace.live_only = true, delta.kind = "text", delta.text = text.as_str())
                }
                Delta::Reasoning(text) => {
                    into_catch
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(text);
                    tracing::event!(name: "model.delta", target: TRACE_TARGET, tracing::Level::DEBUG, trace.live_only = true, delta.kind = "reasoning", delta.text = text.as_str())
                }
                Delta::ToolCall { part, name } => {
                    tracing::event!(name: "model.delta", target: TRACE_TARGET, tracing::Level::DEBUG, trace.live_only = true, delta.kind = "tool_call", delta.part = *part, delta.tool.name = name.as_str())
                }
                Delta::Arguments { part, json } => {
                    tracing::event!(name: "model.delta", target: TRACE_TARGET, tracing::Level::DEBUG, trace.live_only = true, delta.kind = "arguments", delta.part = *part, delta.text = json.as_str())
                }
                Delta::ToolCalled {
                    part,
                    id,
                    name,
                    arguments,
                } => {
                    tracing::event!(name: "model.delta", target: TRACE_TARGET, tracing::Level::DEBUG, trace.live_only = true, delta.kind = "tool_called", delta.part = *part, delta.id = id.as_str(), delta.tool.name = name.as_str(), delta.arguments = arguments.as_str())
                }
            }
            deltas(delta);
        };
        let outcome = async { self.inner.stream(request, &sink).await }
            .instrument(span.clone())
            .await;
        let streamed = caught_reasoning
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .finish();
        record_model_outcome(&span, started, &outcome, streamed);
        outcome
    }
}

/// The tools, adapted at the same seam: each call a `tool.call` span
/// naming the tool, recording its arguments and, on success, the
/// result the host returned, as the driver saw it. Results from the
/// toolserver leg are masked at its choke point upstream, this
/// process's own tools' results are not and are stored as returned,
/// per the stream-the-turn decision (bearer-gated, pruned by
/// dreaming). Both are stored whole, like every content attribute.
pub struct SpanTools {
    inner: Arc<dyn ToolHost>,
}

impl SpanTools {
    pub fn new(inner: Arc<dyn ToolHost>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl ToolHost for SpanTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        self.inner.definitions().await
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        let span = tracing::debug_span!(target: TRACE_TARGET, "tool.call", tool.name = name, tool.ms = tracing::field::Empty, tool.args = tracing::field::Empty, tool.bytes = tracing::field::Empty, tool.result = tracing::field::Empty, error = tracing::field::Empty);
        let started = Instant::now();
        let outcome = async { self.inner.execute(name, arguments).await }
            .instrument(span.clone())
            .await;
        span.record("tool.ms", &(started.elapsed().as_millis() as i64));
        span.record(
            "tool.args",
            &serde_json::to_string(arguments).unwrap_or_default(),
        );
        match &outcome {
            Ok(result) => {
                let rendered = serde_json::to_string(result).unwrap_or_default();
                span.record("tool.bytes", &(rendered.len() as i64));
                span.record("tool.result", &rendered);
            }
            Err(why) => {
                span.record("error", &why.to_string());
            }
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(_kind: &str) -> Value {
        serde_json::json!({ "trace_id": "t1" })
    }

    /// The drop policy: a watcher that never reads loses deltas first and
    /// keeps its registration; a structural frame that finds its queue
    /// full costs the registration instead. The writer and the sink
    /// never block either way (`try_send` only).
    #[test]
    fn deltas_drop_before_a_slow_watcher_is_unregistered() {
        let watchers = TraceWatchers::new();
        let (id, mut rx) = watchers.register();
        // Overflow with deltas: the watcher survives, holding the queue.
        for _ in 0..(WATCHER_QUEUE + 16) {
            watchers.fanout("model.delta", frame("model.delta"));
        }
        assert_eq!(watchers.watchers(), 1, "deltas alone never unregister");
        // A structural frame into the full queue unregisters it.
        watchers.fanout("span.finished", frame("span.finished"));
        assert_eq!(watchers.watchers(), 0, "a slow watcher loses its stream");
        // Drain what was held: only deltas, in order, nothing structural.
        let mut got = Vec::new();
        while let Ok(f) = rx.try_recv() {
            got.push(f.kind);
        }
        assert!(got.iter().all(|k| k == "model.delta"), "{got:?}");
        watchers.unregister(id);
    }

    /// Regression pin: `reply_text` read `head.text()`, and rig's
    /// `head()` carries no content (`content: Vec::new()`, origin and
    /// stop only) — every real provider reply recorded an empty
    /// `model.reply`, so no trace viewer could show what the model
    /// said. The text lives in `content`.
    #[test]
    fn the_recorded_reply_carries_the_models_words() {
        // A reply whose head is content-less, as every provider reply's
        // is (`provider::reply` takes the head from `response.head()`
        // and the words from `response.choice`): the words must still
        // be found, and the calls listed after them.
        let mut reply = ModelReply::tool_calls(vec![("call_1", "bash", serde_json::json!({"command": "true"}))])
            .expect("a named call");
        reply.content.insert(
            0,
            rig_core::completion::AssistantContent::text("something useful"),
        );
        assert_eq!(reply.head.text(), "", "the head carries no content");
        let text = reply_text(&reply);
        assert!(text.starts_with("something useful"), "{text}");
        assert!(text.contains("[tool calls: call_1 bash]"), "{text}");
        // And the plain-speaking reply, no calls: just the words.
        let spoken = ModelReply::text("extremely. i'm a bot of few words");
        assert_eq!(reply_text(&spoken), "extremely. i'm a bot of few words");
    }

    #[test]
    fn a_delta_follows_its_span_start_in_one_queue() {
        let watchers = TraceWatchers::new();
        let (_id, mut rx) = watchers.register();
        watchers.fanout("span.started", frame("span.started"));
        watchers.fanout("model.delta", frame("model.delta"));
        assert_eq!(rx.try_recv().unwrap().kind, "span.started");
        assert_eq!(rx.try_recv().unwrap().kind, "model.delta");
    }
}
