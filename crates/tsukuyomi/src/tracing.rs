//! Traces: what the bot did in a turn, written where the `/trace` stream
//! reads it.
//!
//! The loop (`tsukuyomi-core`) knows nothing of traces — it stays the
//! checkpoint rule and nothing else. The harness wraps the two things a
//! turn reaches out to, per turn, the same way `WakeTools` wraps a tool
//! host: [`TracedModel`] times each model call and keeps its usage and
//! its content, [`TracedTools`] times each tool call and keeps its name,
//! its arguments and its result.
//! [`TurnTrace`] opens the episode and closes it, and owns the background
//! writer: every span is handed to it over a channel and written by a task
//! of its own, so a slow or down store costs a log line, never time on the
//! turn. A trace that cannot be written is dropped, whole, and said once.
//!
//! Content, then, deliberately: a `/trace` viewer should be able to read
//! the turn as it streamed. A `model.call` span therefore carries the
//! request it was sent (the history projection, below), the reasoning
//! the model produced for that call, and the reply — its answer text
//! and the calls it made by id and name, never their arguments, which
//! the `tool.call` span carries as `tool.args` beside `tool.result`.
//! A `tool.call` span carries its arguments and the result the host
//! returned, as the driver saw it. Results from the toolserver leg are
//! already masked at its choke point, upstream of this writer, and
//! nothing here unmasks or bypasses that; results from this process's
//! own tools (memory, wake/routine, tasks, actions) are unmasked and
//! streamed as returned — deliberately, per the stream-the-turn
//! decision: behind the `/trace` bearer token and pruned by dreaming
//! with the rest. Every content attribute is capped at
//! [`MAX_CONTENT_CHARS`] characters with the cut stated in the value —
//! never a silent cut — while the transcript still keeps the whole of
//! it. This content is streamed and stored for debugging only: the
//! `/trace` endpoint stays behind its bearer token, and dreaming still
//! prunes trace and span rows by window like the rest. What a wake was
//! *for* (its note) is the turn's input, not its trace; the `wake`
//! episode for a judge-declined batch carries only that it happened
//! and where.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use rig_core::completion::message::{AssistantContent, UserContent};
use rig_core::completion::{CompletionRequest, Message};
use serde_json::Value;
use surrealdb::types::{Datetime, Object, RecordId};
use tokio::sync::mpsc;
use tsukuyomi_core::{Delta, Model, ModelReply, Result, Sink, ToolDef, ToolHost};
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::trace::Traces;

/// How many span writes may queue behind a slow store before new ones are
/// dropped rather than growing memory without bound. A trace feed is a
/// debugging aid; losing spans past this is the honest failure, and it is
/// said in the log when it happens.
const QUEUE: usize = 256;

/// How much of one content attribute a span keeps, in characters. Past
/// this the value is cut and says so (`…truncated, N chars total`, N the
/// whole text's length): a trace is for reading a turn, not for keeping
/// a second transcript at full length.
const MAX_CONTENT_CHARS: usize = 4000;

/// `text` kept to [`MAX_CONTENT_CHARS`], with the cut stated when it was
/// cut.
fn capped(text: &str) -> String {
    let total = text.chars().count();
    if total <= MAX_CONTENT_CHARS {
        return text.to_string();
    }
    let kept: String = text.chars().take(MAX_CONTENT_CHARS).collect();
    format!("{kept}…truncated, {total} chars total")
}

/// Streamed reasoning fragments, in the order they arrived, kept only to
/// the cap: a model that reasons at length must not grow this writer's
/// memory with it, but the total is counted so the cut can state it.
#[derive(Default)]
struct ReasoningCatch {
    kept: String,
    kept_chars: usize,
    total: usize,
}

impl ReasoningCatch {
    fn push(&mut self, text: &str) {
        self.total += text.chars().count();
        let room = MAX_CONTENT_CHARS.saturating_sub(self.kept_chars);
        if room > 0 {
            let taken: String = text.chars().take(room).collect();
            self.kept_chars += taken.chars().count();
            self.kept.push_str(&taken);
        }
    }

    /// The fragments as one text, capped with the cut stated; `None`
    /// when nothing streamed.
    fn finish(&self) -> Option<String> {
        if self.total == 0 {
            return None;
        }
        if self.total <= MAX_CONTENT_CHARS {
            return Some(self.kept.clone());
        }
        Some(format!(
            "{}…truncated, {} chars total",
            self.kept, self.total
        ))
    }
}

/// The request as a reader reads it: the history the driver sent, one
/// labelled line a part, in the text projection a streamed surface uses
/// — text verbatim, structured data as its JSON, a binary part named
/// instead of dumped, and a tool call by its id and name (its arguments
/// are the `tool.call` span's business, here as in the reply). The
/// request's own tools and documents are not part of the history and
/// are not carried.
fn request_text(request: &CompletionRequest) -> String {
    let mut lines: Vec<String> = Vec::new();
    for message in &request.chat_history {
        match &**message {
            Message::System { content } => lines.push(format!("[System]: {content}")),
            Message::User { content } => {
                for part in content {
                    match part {
                        UserContent::Text(text) => {
                            lines.push(format!("[User]: {}", text.text))
                        }
                        UserContent::ToolResult(result) => lines.push(format!(
                            "[Tool result {}]: {}",
                            result.name.as_str(),
                            result
                                .content
                                .iter()
                                .map(|part| part.to_text("[image]"))
                                .collect::<String>()
                        )),
                        UserContent::Image(_) => lines.push("[User]: [image]".to_string()),
                        other => lines.push(format!(
                            "[User]: {}",
                            serde_json::to_string(other).unwrap_or_default()
                        )),
                    }
                }
            }
            Message::Assistant(assistant) => {
                for part in &assistant.content {
                    match part {
                        AssistantContent::Text(text) => {
                            lines.push(format!("[Assistant]: {}", text.text))
                        }
                        AssistantContent::Reasoning(reasoning) => {
                            if !reasoning.text.is_empty() {
                                lines.push(format!(
                                    "[Assistant reasoning]: {}",
                                    reasoning.text
                                ));
                            }
                        }
                        AssistantContent::ToolCall(call) => lines.push(format!(
                            "[Assistant tool calls]: {} {}",
                            call.id, call.function.name
                        )),
                        AssistantContent::Image(_) => {
                            lines.push("[Assistant]: [image]".to_string())
                        }
                        other => lines.push(format!(
                            "[Assistant]: {}",
                            serde_json::to_string(other).unwrap_or_default()
                        )),
                    }
                }
            }
        }
    }
    lines.join("\n")
}

/// The reply as a reader reads it: the answer text — the head's text
/// projection, its text blocks concatenated — then the calls it made,
/// by id and name. Their arguments are not repeated here; the
/// `tool.call` spans carry them.
fn reply_text(reply: &ModelReply) -> String {
    let mut text = reply.head.text();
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
/// with its duration and the usage the provider reported, and its content
/// — the request it was sent, the reasoning it produced (`model.reasoning`,
/// from the streamed fragments when it streamed) and its reply — so the
/// span reads, in order, as the turn streamed: history sent, reasoning,
/// answer. Arguments are never duplicated here; `tool.call` spans own them.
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

    /// Close a span. `asked` is the request's projection, taken before the
    /// call consumed the request. `streamed_reasoning` is the reasoning
    /// the stream produced, already capped; `None` on a complete call (or
    /// a stream that produced none), where the reply's own reasoning
    /// blocks are the source instead.
    fn end_span(
        &self,
        span: &RecordId,
        started: Instant,
        outcome: &Result<ModelReply>,
        asked: &str,
        streamed_reasoning: Option<String>,
    ) {
        let (status, error) = match outcome {
            Ok(_) => (SpanStatus::Ok, None),
            Err(why) => (SpanStatus::Error, Some(why.to_string())),
        };
        let mut attrs = Object::new();
        attrs.insert("model.ms", started.elapsed().as_millis() as i64);
        attrs.insert("model.request", capped(asked));
        if let Ok(reply) = outcome {
            attrs.insert("model.tokens.in", i64::try_from(reply.usage.input_tokens.unwrap_or_default()).unwrap_or(i64::MAX));
            attrs.insert("model.tokens.out", i64::try_from(reply.usage.output_tokens.unwrap_or_default()).unwrap_or(i64::MAX));
            attrs.insert("model.reply", capped(&reply_text(reply)));
        }
        let reasoning = streamed_reasoning.or_else(|| match outcome {
            Ok(reply) => Some(capped(&reasoning_text(reply))),
            Err(_) => None,
        });
        if let Some(reasoning) = reasoning.filter(|text| !text.is_empty()) {
            attrs.insert("model.reasoning", reasoning);
        }
        self.tracer.finish_span(span, status, error, attrs);
    }
}

#[async_trait]
impl Model for TracedModel {
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply> {
        let started = Instant::now();
        let span = self.begin_span().await;
        let asked = if self.handles.is_some() {
            request_text(&request)
        } else {
            String::new()
        };
        let outcome = self.inner.complete(request).await;
        if let Some(span) = &span {
            self.end_span(span, started, &outcome, &asked, None);
        }
        outcome
    }

    async fn stream(&self, request: CompletionRequest, deltas: Sink<'_>) -> Result<ModelReply> {
        let started = Instant::now();
        let span = self.begin_span().await;
        let asked = if self.handles.is_some() {
            request_text(&request)
        } else {
            String::new()
        };
        // The reasoning, aggregated from the fragments as they stream (in
        // order, capped as they accumulate) while every fragment still
        // reaches the caller's sink untouched: the trace reads the turn
        // as it streamed, and a stream keeps reasoning the settled reply
        // may not.
        let caught_reasoning = Arc::new(Mutex::new(ReasoningCatch::default()));
        let into_catch = Arc::clone(&caught_reasoning);
        let sink = |delta: Delta| {
            if let Delta::Reasoning(text) = &delta {
                into_catch
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(text);
            }
            deltas(delta);
        };
        let outcome = self.inner.stream(request, &sink).await;
        if let Some(span) = &span {
            let streamed = caught_reasoning
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .finish();
            self.end_span(span, started, &outcome, &asked, streamed);
        }
        outcome
    }
}

/// The tools, traced: each call a `tool.call` span naming the tool, its
/// duration and its outcome, carrying `tool.args` (the arguments as the
/// model sent them) and, on success, `tool.result` — the result value as
/// the host returned it, as the driver saw it — the toolserver leg's
/// results are masked at its choke point upstream, this process's own
/// tools' results are not and are stored as returned, per the
/// stream-the-turn decision (bearer-gated, pruned by dreaming). Both are capped like every content attribute.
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
            attrs.insert(
                "tool.args",
                capped(&serde_json::to_string(arguments).unwrap_or_default()),
            );
            if let Ok(result) = &outcome {
                let rendered = serde_json::to_string(result).unwrap_or_default();
                attrs.insert("tool.bytes", rendered.len() as i64);
                attrs.insert("tool.result", capped(&rendered));
            }
            self.tracer.finish_span(span, status, error, attrs);
        }
        outcome
    }
}
