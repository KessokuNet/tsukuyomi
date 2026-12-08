//! The tracer, as types: one episode, and the spans inside it.
//!
//! Mirrors `schema/migrations/0004_trace.surql`.

use surrealdb::types::{Datetime, Object, RecordId, SurrealValue};

/// `trace` — one episode as the tracer saw it: a root for spans, a handle for an export.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Trace {
    pub id: Option<RecordId>,
    /// The 32-hex id the tracer and its logs use; unique.
    pub trace_id: String,
    /// What the episode is: wake, child, routine, send, tool.
    pub name: String,
    pub conversation: Option<RecordId>,
    pub run: Option<RecordId>,
    pub wake: Option<RecordId>,
    /// The root span, set once the first span exists.
    pub root: Option<RecordId>,
    pub status: SpanStatus,
    pub attributes: Object,
    pub started_at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl Trace {
    pub const TABLE: &'static str = "trace";
}

/// `span` — one interval of a trace, with a status and attributes.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Span {
    pub id: Option<RecordId>,
    /// The tracer's id for the span; unique.
    pub span_id: String,
    pub trace: RecordId,
    pub parent: Option<RecordId>,
    /// Such as `model.call`, `tool.call`, `wake`, `send`.
    pub name: String,
    /// Denormalised from the trace, so a conversation's spans are one indexed read.
    pub conversation: Option<RecordId>,
    pub status: SpanStatus,
    pub error: Option<String>,
    /// Whatever the span wants to say, as data: `{task.id, phase, outcome}`.
    pub attributes: Object,
    /// Spans this one refers to without being their parent.
    pub links: Vec<RecordId>,
    pub start_at: Datetime,
    pub end_at: Option<Datetime>,
}

impl Span {
    pub const TABLE: &'static str = "span";
}

/// The status union both `trace.status` and `span.status` use.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum SpanStatus {
    Ok,
    Error,
    Unset,
}
