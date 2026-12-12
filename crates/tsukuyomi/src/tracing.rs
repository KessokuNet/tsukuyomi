//! Traces: what the bot did in a turn, written where the `/trace` stream
//! reads it.
//!
//! The loop (`tsukuyomi-core`) knows nothing of traces — it stays the
//! checkpoint rule and nothing else. The harness wraps the two things a
//! turn reaches out to, per turn, the same way `WakeTools` wraps a tool
//! host: [`TracedModel`] times each model call and keeps its usage,
//! [`TracedTools`] times each tool call and keeps its name and outcome.
//! [`TurnTrace`] opens the episode and closes it, and owns the background
//! writer: every span is handed to it over a channel and written by a task
//! of its own, so a slow or down store costs a log line, never time on the
//! turn. A trace that cannot be written is dropped, whole, and said once.
//!
//! Facts only, as pots' turn bus carried them: names, timings, token
//! counts, outcomes. Never tool arguments or outputs — the transcript
//! already keeps those, and a debug feed that copied them would leak into
//! every viewer. What a wake was *for* (its note) is the turn's input, not
//! its trace; the `wake` episode for a judge-declined batch carries only
//! that it happened and where.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use serde_json::Value;
use surrealdb::types::{Datetime, Object, RecordId};
use tokio::sync::mpsc;
use tsukuyomi_core::{Model, ModelReply, Result, Sink, ToolDef, ToolHost};
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::trace::Traces;

/// How many span writes may queue behind a slow store before new ones are
/// dropped rather than growing memory without bound. A trace feed is a
/// debugging aid; losing spans past this is the honest failure, and it is
/// said in the log when it happens.
const QUEUE: usize = 256;

/// One write for the background task: a span opened, a span closed, or the
/// trace itself closed. Ordered by the channel; the task is the only writer.
enum Write {
    Begin {
        name: String,
        conversation: Option<String>,
        attributes: Object,
        reply: tokio::sync::oneshot::Sender<Result<(RecordId, RecordId, String)>>, 
    },
    Span {
        trace: RecordId,
        parent: Option<RecordId>,
        conversation: Option<RecordId>,
        name: String,
        status: SpanStatus,
        error: Option<String>,
        attributes: Object,
        start: Datetime,
        reply: tokio::sync::oneshot::Sender<Result<RecordId>>,
    },
    FinishSpan {
        span: RecordId,
        status: SpanStatus,
        error: Option<String>,
        attributes: Object,
    },
    Finish {
        trace: RecordId,
        status: SpanStatus,
        attributes: Object,
    },
}


/// The background writer: every write a turn traces, in order, on its own
/// task. `Traces` itself is the store client; this is only its queue.
async fn write_loop(traces: Traces, mut rx: mpsc::Receiver<Write>) {
    let mut complained = false;
    while let Some(write) = rx.recv().await {
        let result = match write {
            Write::Begin { name, conversation, attributes, reply } => {
                let made = traces.begin(&name, conversation.as_deref(), attributes).await;
                let _ = reply.send(made);
                continue;
            }
            Write::Span { trace, parent, conversation, name, status, error, attributes, start, reply } => {
                let made = traces
                    .span(&trace, parent, conversation, &name, status, error, attributes, start)
                    .await
                    .map(|(record, _)| record);
                let _ = reply.send(made);
                continue;
            }
            Write::FinishSpan { span, status, error, attributes } => {
                traces.finish_span(&span, status, error, attributes).await
            }
            Write::Finish { trace, status, attributes } => {
                traces.finish(&trace, status, attributes).await
            }
        };
        if let Err(error) = result {
            if !complained {
                complained = true;
                tracing::warn!(%error, "trace writes are failing; spans are being lost");
            }
        } else if complained {
            complained = false;
            tracing::info!("trace writes recovered");
        }
    }
}

/// The handle a turn traces through: cheap to clone into the wrappers.
#[derive(Clone)]
pub struct Tracer {
    tx: mpsc::Sender<Write>,
}

impl Tracer {
    /// A tracer whose writes drain into `traces` on a background task.
    ///
    /// The task ends when the last handle drops (bot shutdown).
    pub fn spawn(traces: Traces) -> Self {
        let (tx, rx) = mpsc::channel(QUEUE);
        tokio::spawn(write_loop(traces, rx));
        Self { tx }
    }

    fn send(&self, write: Write) -> bool {
        // Non-blocking on purpose: a turn never waits on the trace queue,
        // and a full queue drops the span with one log line, not a stall.
        match self.tx.try_send(write) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, "a trace write was dropped: the queue is full or the writer ended");
                false
            }
        }
    }

    /// Ask the writer to begin an episode and wait for its ids: the one
    /// write a turn does wait on, because every span after it needs them.
    /// Bounded by the caller's timeout, if it sets one.
    async fn begin(
        &self,
        name: &str,
        conversation: Option<&str>,
        attributes: Object,
    ) -> Option<(RecordId, RecordId, String)> {
        let (reply, back) = tokio::sync::oneshot::channel();
        if !self.send(Write::Begin {
            name: name.to_string(),
            conversation: conversation.map(str::to_string),
            attributes,
            reply,
        }) {
            return None;
        }
        match back.await {
            Ok(Ok(ids)) => Some(ids),
            Ok(Err(error)) => {
                tracing::warn!(%error, "a trace could not be opened; this turn is untraced");
                None
            }
            Err(_) => {
                tracing::warn!("a trace could not be opened; this turn is untraced");
                None
            }
        }
    }

    async fn span(
        &self,
        trace: &RecordId,
        parent: Option<RecordId>,
        conversation: Option<RecordId>,
        name: &str,
        start: Datetime,
    ) -> Option<RecordId> {
        let (reply, back) = tokio::sync::oneshot::channel();
        if !self.send(Write::Span {
            trace: trace.clone(),
            parent,
            conversation,
            name: name.to_string(),
            status: SpanStatus::Unset,
            error: None,
            attributes: Object::new(),
            start,
            reply,
        }) {
            return None;
        }
        match back.await {
            Ok(Ok(record)) => Some(record),
            _ => None,
        }
    }

    fn finish_span(&self, span: &RecordId, status: SpanStatus, error: Option<String>, attributes: Object) {
        self.send(Write::FinishSpan {
            span: span.clone(),
            status,
            error,
            attributes,
        });
    }

    fn finish_trace(&self, trace: &RecordId, status: SpanStatus, attributes: Object) {
        self.send(Write::Finish {
            trace: trace.clone(),
            status,
            attributes,
        });
    }
}

/// One turn's episode, open while the turn runs.
///
/// `None` inside when the trace could not be opened (store down, queue
/// full): the wrappers then do nothing, and the turn runs untraced exactly
/// as it would without this module.
pub struct TurnTrace {
    tracer: Tracer,
    trace: Option<RecordId>,
    root: Option<RecordId>,
    trace_id: String,
    started: Instant,
    calls: u64,
    tools: u64,
    tokens_in: u64,
    tokens_out: u64,
}

impl TurnTrace {
    /// Open the episode for a turn in `conversation` (its key, as the loop
    /// names it). `attributes` are the turn's opening facts.
    pub async fn open(tracer: Tracer, name: &str, conversation: &str, attributes: Object) -> Self {
        let opened = tracer.begin(name, Some(conversation), attributes).await;
        let (trace, root, trace_id) = match opened {
            Some((trace, root, id)) => (Some(trace), Some(root), id),
            None => (None, None, String::new()),
        };
        Self {
            tracer,
            trace,
            root,
            trace_id,
            started: Instant::now(),
            calls: 0,
            tools: 0,
            tokens_in: 0,
            tokens_out: 0,
        }
    }

    /// The episode's tracer id, for logs that want to name the turn.
    pub fn trace_id(&self) -> &str {
        &self.trace_id
    }

    /// The handles the per-turn wrappers record spans under, when the
    /// episode opened. `None` when it did not: wrappers then do nothing.
    pub fn handles(&self) -> Option<TurnTraceHandles> {
        Some(TurnTraceHandles {
            trace: self.trace.clone()?,
            root: self.root.clone()?,
        })
    }

    /// Close the episode with its outcome. `error` is the turn's failure,
    /// when it has one; the facts merge onto the trace row.
    pub fn finish(self, error: Option<&str>) {
        let Some(trace) = &self.trace else {
            return;
        };
        let mut attrs = Object::new();
        attrs.insert("turn.calls", self.calls as i64);
        attrs.insert("turn.tools", self.tools as i64);
        attrs.insert("turn.ms", self.started.elapsed().as_millis() as i64);
        attrs.insert("turn.tokens.in", self.tokens_in as i64);
        attrs.insert("turn.tokens.out", self.tokens_out as i64);
        if let Some(why) = error {
            attrs.insert("turn.error", why);
        }
        let status = if error.is_some() { SpanStatus::Error } else { SpanStatus::Ok };
        if let Some(root) = &self.root {
            self.tracer.finish_span(root, status, error.map(str::to_string), Object::new());
        }
        self.tracer.finish_trace(trace, status, attrs);
    }
}

/// What a traced turn hands its wrappers: the trace and root records.
#[derive(Clone)]
pub struct TurnTraceHandles {
    pub trace: RecordId,
    pub root: RecordId,
}

/// The model, traced: each call a `model.call` span under the turn's root,
/// with its duration and the usage the provider reported.
pub struct TracedModel {
    inner: Arc<dyn Model>,
    tracer: Tracer,
    handles: Option<TurnTraceHandles>,
}

impl TracedModel {
    /// Wrap `inner` for the turn `handles` names (`None` wraps untraced).
    pub fn new(inner: Arc<dyn Model>, tracer: Tracer, handles: Option<TurnTraceHandles>) -> Self {
        Self { inner, tracer, handles }
    }

    async fn begin_span(&self) -> Option<RecordId> {
        let h = self.handles.as_ref()?;
        self.tracer
            .span(&h.trace, Some(h.root.clone()), None, "model.call", Datetime::now())
            .await
    }

    fn end_span(&self, span: &RecordId, started: Instant, outcome: &Result<ModelReply>) {
        let (status, error) = match outcome {
            Ok(_) => (SpanStatus::Ok, None),
            Err(why) => (SpanStatus::Error, Some(why.to_string())),
        };
        let mut attrs = Object::new();
        attrs.insert("model.ms", started.elapsed().as_millis() as i64);
        if let Ok(reply) = outcome {
            attrs.insert("model.tokens.in", i64::try_from(reply.usage.input_tokens.unwrap_or_default()).unwrap_or(i64::MAX));
            attrs.insert("model.tokens.out", i64::try_from(reply.usage.output_tokens.unwrap_or_default()).unwrap_or(i64::MAX));
        }
        self.tracer.finish_span(span, status, error, attrs);
    }
}

#[async_trait]
impl Model for TracedModel {
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply> {
        let started = Instant::now();
        let span = self.begin_span().await;
        let outcome = self.inner.complete(request).await;
        if let Some(span) = &span {
            self.end_span(span, started, &outcome);
        }
        outcome
    }

    async fn stream(&self, request: CompletionRequest, deltas: Sink<'_>) -> Result<ModelReply> {
        let started = Instant::now();
        let span = self.begin_span().await;
        let outcome = self.inner.stream(request, deltas).await;
        if let Some(span) = &span {
            self.end_span(span, started, &outcome);
        }
        outcome
    }
}

/// The tools, traced: each call a `tool.call` span naming the tool, its
/// duration and its outcome — never its arguments or its result body.
pub struct TracedTools {
    inner: Arc<dyn ToolHost>,
    tracer: Tracer,
    handles: Option<TurnTraceHandles>,
}

impl TracedTools {
    /// Wrap `inner` for the turn `handles` names (`None` wraps untraced).
    pub fn new(inner: Arc<dyn ToolHost>, tracer: Tracer, handles: Option<TurnTraceHandles>) -> Self {
        Self { inner, tracer, handles }
    }
}

#[async_trait]
impl ToolHost for TracedTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        self.inner.definitions().await
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        let started = Instant::now();
        let span = match &self.handles {
            Some(h) => {
                self.tracer
                    .span(&h.trace, Some(h.root.clone()), None, "tool.call", Datetime::now())
                    .await
            }
            None => None,
        };
        let outcome = self.inner.execute(name, arguments).await;
        if let Some(span) = &span {
            let (status, error) = match &outcome {
                Ok(_) => (SpanStatus::Ok, None),
                Err(why) => (SpanStatus::Error, Some(why.to_string())),
            };
            let mut attrs = Object::new();
            attrs.insert("tool.name", name);
            attrs.insert("tool.ms", started.elapsed().as_millis() as i64);
            if let Ok(result) = &outcome {
                let bytes = serde_json::to_vec(result).map(|v| v.len()).unwrap_or(0);
                attrs.insert("tool.bytes", bytes as i64);
            }
            self.tracer.finish_span(span, status, error, attrs);
        }
        outcome
    }
}
