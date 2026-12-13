//! Traces: one episode per traced unit of the bot's life — a turn, an
//! intake batch, an ingress delivery, a judge decision, a firing, a
//! task — its spans inside it, read back for the `/trace` stream. The
//! same rows are the stream's replay memory; the live push rides the
//! writer in-process (see `tsukuyomi::tracing`), never this reader.
//!
//! The schema (0004) has been here since the first migrations — `trace` and
//! `span` rows with the tracer's own hex ids — and until now nothing wrote
//! them: recall could search the transcript, but *what the bot did* in a
//! turn (which model calls, which tools, how long, what it cost) was only
//! in logs. This module is the writer and the reader:
//!
//! * **Write** — the harness opens a trace at a turn's start, records
//!   `model.call` and `tool.call` spans around each call it makes, and
//!   finishes the trace at the turn's end. A judge-declined batch is a
//!   `wake` trace with no turn inside it. Span attributes carry facts
//!   (names, timings, usage, outcomes) and, on `model.call`/`tool.call`
//!   spans, the outputs stored whole by the writer — reasoning, reply,
//!   tool arguments and results, never requests (a result as the host
//!   returned it; the toolserver leg's results are masked
//!   upstream, this process's own tools' results are streamed as returned) — because the `/trace` stream
//!   is the turn as it streamed, for debugging: behind its bearer token,
//!   and pruned by dreaming with the rest of the trace rows.
//! * **Read** — [`Traces::since`] is the tail cursor the `/trace` SSE
//!   handler polls: every trace and span at or after a point, oldest
//!   first, with the record ids that make a stable cursor.
//!
//! Rows are written through the typed store the same way `runs.rs` writes
//! conversations: one query per span, best-effort at the caller's layer (a
//! trace write that fails is logged there, never failing the turn).

use chrono::{DateTime, Utc};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{Datetime, Object, RecordId};
use tsukuyomi_core::{Error, Result};

use crate::model::{Span, SpanStatus, Trace};
use crate::typed::TypedStore;

/// One span as the tail reads it: the row, with its tidied times.
#[derive(Debug, Clone, PartialEq)]
pub struct TracedSpan {
    /// `span:<ulid>`.
    pub id: String,
    /// The tracer's span id, as the SSE stream names it.
    pub span_id: String,
    /// The tracer's trace id it belongs to.
    pub trace_id: String,
    /// `trace:<ulid>`.
    pub trace: String,
    /// Its parent span's id, when it has one.
    pub parent: Option<String>,
    /// `model.call`, `tool.call`, `turn`, `wake`, …
    pub name: String,
    pub status: SpanStatus,
    pub error: Option<String>,
    /// The span's facts, as data (read back as JSON: the row's object
    /// as the server answered it, not the writer's Surreal object).
    pub attributes: serde_json::Map<String, serde_json::Value>,
    pub start_at: DateTime<Utc>,
    pub end_at: Option<DateTime<Utc>>,
}

/// One trace as the tail reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct TracedEpisode {
    /// `trace:<ulid>`.
    pub id: String,
    pub trace_id: String,
    /// `turn`, `wake`, `child`, …
    pub name: String,
    /// The conversation key it ran in, resolved from the row's link.
    pub conversation: Option<String>,
    pub status: SpanStatus,
    pub attributes: serde_json::Map<String, serde_json::Value>,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    /// Its spans, oldest first.
    pub spans: Vec<TracedSpan>,
}

/// The trace writer and tail reader, over one typed connection.
#[derive(Debug, Clone)]
pub struct Traces {
    store: TypedStore<Any>,
}

impl Traces {
    /// Traces in `db`'s database.
    pub fn new(db: Surreal<Any>) -> Self {
        Self {
            store: TypedStore::new(db),
        }
    }

    /// Open an episode: the `trace` row and its root span, of one piece.
    ///
    /// `trace_id` (32 hex) and `root_span_id` (16 hex) are minted by the
    /// caller — the tracing layer that owns span identity — so the rows
    /// it writes carry exactly the ids its live frames name. Returns the
    /// trace record id, the root span's record id, and the trace's
    /// tracer id. The conversation is linked when `conversation_key` names one
    /// that exists; an unknown key leaves the link empty rather than
    /// inventing a conversation a trace has no business creating.
    pub async fn begin(
        &self,
        name: &str,
        conversation_key: Option<&str>,
        attributes: Object,
        trace_id: &str,
        root_span_id: &str,
    ) -> Result<(RecordId, RecordId, String)> {
        let trace_id = trace_id.to_string();
        let started = Datetime::now();
        let conversation = match conversation_key {
            Some(key) => self.conversation_id(key).await?,
            None => None,
        };
        let trace = self
            .store
            .create(
                Trace::TABLE,
                Trace {
                    id: None,
                    trace_id: trace_id.clone(),
                    name: name.to_string(),
                    conversation: conversation.clone(),
                    run: None,
                    wake: None,
                    root: None,
                    status: SpanStatus::Unset,
                    attributes,
                    started_at: started,
                    ended_at: None,
                },
            )
            .await?;
        let trace_record = trace
            .id
            .clone()
            .ok_or_else(|| Error::Store("the trace kept no id".into()))?;
        let root = self
            .span(
                &trace_record,
                None,
                conversation,
                name,
                SpanStatus::Unset,
                None,
                Object::new(),
                started,
                root_span_id,
            )
            .await?;
        self.store
            .client()
            .query("UPDATE $t SET root = $r;")
            .bind(("t", trace_record.clone()))
            .bind(("r", root.0.clone()))
            .await
            .map_err(store_err("setting the trace root"))?
            .check()
            .map_err(store_err("setting the trace root"))?;
        // The third element is the trace's tracer id (32 hex), not the root
        // span's (16 hex): callers name episodes by it in logs and streams.
        Ok((trace_record, root.0, trace_id))
    }

    /// Record one span inside `trace_record` under the caller's minted
    /// `span_id` (16 hex; see [`Traces::begin`]), returning its record id
    /// and tracer span id.
    #[allow(clippy::too_many_arguments)]
    pub async fn span(
        &self,
        trace_record: &RecordId,
        parent: Option<RecordId>,
        conversation: Option<RecordId>,
        name: &str,
        status: SpanStatus,
        error: Option<String>,
        attributes: Object,
        start: Datetime,
        span_id: &str,
    ) -> Result<(RecordId, String)> {
        let span_id = span_id.to_string();
        let made = self
            .store
            .create(
                Span::TABLE,
                Span {
                    id: None,
                    span_id: span_id.clone(),
                    trace: trace_record.clone(),
                    parent,
                    name: name.to_string(),
                    conversation,
                    status,
                    error,
                    attributes,
                    links: Vec::new(),
                    start_at: start,
                    end_at: None,
                },
            )
            .await?;
        let record = made
            .id
            .ok_or_else(|| Error::Store("the span kept no id".into()))?;
        Ok((record, span_id))
    }

    /// Close a span: its end, status and error, and any attributes to merge
    /// in (later keys win).
    pub async fn finish_span(
        &self,
        span: &RecordId,
        status: SpanStatus,
        error: Option<String>,
        attributes: Object,
    ) -> Result<()> {
        self.store
            .client()
            .query("UPDATE $s SET end_at = time::now(), status = $status, error = $error, attributes += $attrs;")
            .bind(("s", span.clone()))
            .bind(("status", status_text(status)))
            .bind(("error", error))
            .bind(("attrs", attributes))
            .await
            .map_err(store_err("finishing a span"))?
            .check()
            .map_err(store_err("finishing a span"))?;
        Ok(())
    }

    /// Close the trace itself: end, status, and attributes to merge in.
    pub async fn finish(
        &self,
        trace: &RecordId,
        status: SpanStatus,
        attributes: Object,
    ) -> Result<()> {
        self.store
            .client()
            .query("UPDATE $t SET ended_at = time::now(), status = $status, attributes += $attrs;")
            .bind(("t", trace.clone()))
            .bind(("status", status_text(status)))
            .bind(("attrs", attributes))
            .await
            .map_err(store_err("finishing a trace"))?
            .check()
            .map_err(store_err("finishing a trace"))?;
        Ok(())
    }

    /// The conversation record for `key`, when one exists.
    async fn conversation_id(&self, key: &str) -> Result<Option<RecordId>> {
        let mut response = self
            .store
            .client()
            .query("SELECT VALUE id FROM conversation WHERE key = $key LIMIT 1;")
            .bind(("key", key.to_string()))
            .await
            .map_err(store_err("finding the conversation"))?;
        let ids: Vec<RecordId> = response
            .take(0)
            .map_err(store_err("finding the conversation"))?;
        Ok(ids.into_iter().next())
    }

    /// Episodes that started at or after `since`, newest `limit` traces,
    /// returned oldest first with their spans.
    ///
    /// `since` is the tail cursor: a viewer reconnecting passes the last
    /// time it saw and gets everything since, nothing twice (span rows
    /// carry their own `start_at`, and a trace spans the window between
    /// its start and its end).
    pub async fn since(&self, since: DateTime<Utc>, limit: usize) -> Result<Vec<TracedEpisode>> {
        let since = Datetime::from(since);
        let mut response = self
            .store
            .client()
            .query(
                "SELECT <string> id AS id, trace_id, name, status, attributes, started_at, ended_at, \
                        conversation.key AS conversation_key \
                 FROM trace WHERE started_at >= $since ORDER BY started_at DESC LIMIT $limit;",
            )
            .bind(("since", since))
            .bind(("limit", limit as i64))
            .await
            .map_err(store_err("reading traces"))?;
        let rows: Vec<serde_json::Value> = response.take(0).map_err(store_err("reading traces"))?;
        let mut episodes = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(id) = row.get("id").and_then(serde_json::Value::as_str) else {
                continue;
            };
            let trace_id = text(&row, "trace_id").unwrap_or_default();
            let mut spans = self.spans_of(id).await?;
            for span in &mut spans {
                span.trace_id.clone_from(&trace_id);
            }
            episodes.push(TracedEpisode {
                id: id.to_string(),
                trace_id: trace_id.clone(),
                name: text(&row, "name").unwrap_or_default(),
                conversation: text(&row, "conversation_key"),
                status: status_of(text(&row, "status").as_deref()),
                attributes: object(&row),
                started_at: at(&row, "started_at").unwrap_or_default(),
                ended_at: at(&row, "ended_at"),
                spans,
            });
        }
        episodes.reverse();
        Ok(episodes)
    }

    async fn spans_of(&self, trace_id_record: &str) -> Result<Vec<TracedSpan>> {
        let mut response = self
            .store
            .client()
            .query(
                "SELECT <string> id AS id, span_id, <string> trace AS trace, \
                        parent.span_id AS parent_span_id, name, status, error, attributes, start_at, end_at \
                 FROM span WHERE trace = type::record('trace', $key) ORDER BY start_at;",
            )
            .bind(("key", record_key(trace_id_record)))
            .await
            .map_err(store_err("reading spans"))?;
        let rows: Vec<serde_json::Value> = response.take(0).map_err(store_err("reading spans"))?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                Some(TracedSpan {
                    id: text(row, "id")?,
                    span_id: text(row, "span_id")?,
                    trace_id: String::new(),
                    trace: text(row, "trace")?,
                    // The parent's tracer span id (not its record id), so a
                    // replayed frame names its parent exactly as the live
                    // frame that started it did.
                    parent: text(row, "parent_span_id"),
                    name: text(row, "name")?,
                    status: status_of(text(row, "status").as_deref()),
                    error: text(row, "error"),
                    attributes: object(row),
                    start_at: at(row, "start_at")?,
                    end_at: at(row, "end_at"),
                })
            })
            .collect())
    }
}

fn store_err(what: &'static str) -> impl Fn(surrealdb::Error) -> Error {
    move |error| Error::Store(format!("{what}: {error}"))
}

fn status_text(status: SpanStatus) -> &'static str {
    match status {
        SpanStatus::Ok => "ok",
        SpanStatus::Error => "error",
        SpanStatus::Unset => "unset",
    }
}

fn status_of(text: Option<&str>) -> SpanStatus {
    match text {
        Some("ok") => SpanStatus::Ok,
        Some("error") => SpanStatus::Error,
        _ => SpanStatus::Unset,
    }
}

fn text(row: &serde_json::Value, field: &str) -> Option<String> {
    row.get(field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn at(row: &serde_json::Value, field: &str) -> Option<DateTime<Utc>> {
    text(row, field)
        .and_then(|value| DateTime::parse_from_rfc3339(&value).ok())
        .map(|at| at.with_timezone(&Utc))
}

/// A row's `attributes` object as JSON data, `{}` when it is not one.
/// Deserializing into the writer's Surreal `Object` silently failed
/// (unwrap_or_default to empty), dropping every attribute on read-back
/// while the rows in the database were correct — the read model is
/// plain JSON so what the server answered is what callers get.
fn object(row: &serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    match row.get("attributes").and_then(serde_json::Value::as_object) {
        Some(map) => map.clone(),
        None => serde_json::Map::new(),
    }
}

/// The key part of a `<string> id` (`trace:01J…` -> `01J…`), for binding
/// back through `type::record` without a typed `RecordId` parse.
fn record_key(id: &str) -> String {
    id.split_once(':')
        .map(|(_, key)| key.to_string())
        .unwrap_or_else(|| id.to_string())
}
