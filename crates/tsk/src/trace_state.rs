//! The trace TUI's state: decoded `/trace` events folded into episodes and
//! span trees. Rendering reads this and never writes it; the loop feeds it
//! one event at a time. That separation is what makes the folding testable
//! without a terminal.
//!
//! Events are the endpoint's frames (`platforms/trace.rs`): `trace.created`,
//! `span.started`, `span.finished`, `trace.finished`, `trace.failed`, and
//! live-only `model.delta`; `episode_started`/`episode_finished` (and
//! `episode_failed`) are accepted as aliases for the created/finished
//! kinds. One trace answers to two ids on the wire: the top-level
//! `trace_id` is the tracer's 32-hex id (live frames and every frame's
//! routing key), while the trace row's `id` is the store's `trace:<ulid>`
//! (on created/finished frames, including replay). Both bind to the one
//! episode here — keying the created frame by its row id and the span
//! frames by the tracer id split one trace into a header-only running
//! shell and a span-only stub. A span's finished frame carries its stored
//! attributes whole, so finishing a span replaces whatever its live deltas
//! accumulated with those attributes; deltas for a finished span are dropped.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

static NULL: Value = Value::Null;

/// One episode (a turn, a wake, …): a trace and the spans inside it.
#[derive(Debug, Clone)]
pub struct Episode {
    pub name: String,
    pub conversation: Option<String>,
    pub status: String,
    pub started_at: String,
    pub ended_at: Option<String>,
    /// Spans in the order their first frame arrived; the tree rows sort
    /// siblings by start time over this.
    pub spans: Vec<Span>,
}

impl Episode {
    fn stub() -> Self {
        Self {
            name: String::new(),
            conversation: None,
            status: String::new(),
            started_at: String::new(),
            ended_at: None,
            spans: Vec::new(),
        }
    }

    /// Whether the episode has ended (its finished or failed frame arrived).
    pub fn ended(&self) -> bool {
        self.ended_at.is_some()
    }

    /// The span with this id, if it has been seen.
    pub fn span(&self, span_id: &str) -> Option<&Span> {
        self.spans.iter().find(|span| span.span_id == span_id)
    }

    fn span_mut(&mut self, span_id: &str) -> Option<&mut Span> {
        self.spans.iter_mut().find(|span| span.span_id == span_id)
    }

    /// How long the episode ran, when both ends are known.
    pub fn duration_ms(&self) -> Option<i64> {
        let ended = self.ended_at.as_deref()?;
        duration_between(&self.started_at, ended)
    }
}

/// One span in an episode: its identity and times, its stored attributes
/// once finished, and the text its live deltas accumulated while running.
#[derive(Debug, Clone)]
pub struct Span {
    pub span_id: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub status: String,
    pub error: Option<String>,
    pub started_at: String,
    pub ended_at: Option<String>,
    /// The stored attributes, whole, as the finished frame carried them.
    pub attributes: Value,
    /// Whether the finished frame arrived: the attributes are authoritative
    /// from then on, and later deltas are dropped.
    pub finished: bool,
    /// Live `model.delta` text by delta kind (`text`, `reasoning`, …),
    /// accumulated only while the span runs.
    pub live: HashMap<String, String>,
}

impl Span {
    fn stub(span_id: &str) -> Self {
        Self {
            span_id: span_id.to_string(),
            parent_id: None,
            name: String::new(),
            status: String::new(),
            error: None,
            started_at: String::new(),
            ended_at: None,
            attributes: Value::Object(Default::default()),
            finished: false,
            live: HashMap::new(),
        }
    }

    /// How long the span ran, when both ends are known.
    pub fn duration_ms(&self) -> Option<i64> {
        let ended = self.ended_at.as_deref()?;
        duration_between(&self.started_at, ended)
    }

    /// The span as readable lines, the way a CLI agent harness shows it
    /// (the old `kaguya-tail` renderer is the model): a running span
    /// streams its deltas — reply text as paragraphs, reasoning as a
    /// dimmed `~` summary — and a finished span shows its outcome:
    /// tool args summarized (never a raw JSON blob), tool output
    /// unwrapped and capped, model replies and turn answers as text.
    /// Empty when there is nothing worth showing.
    pub fn summary_lines(&self) -> Vec<String> {
        if self.finished {
            return finished_summary(&self.name, &self.attributes);
        }
        let mut lines = Vec::new();
        if let Some(text) = self.live.get("text") {
            lines.extend(text.lines().take(12).map(str::to_string));
        }
        // Reasoning stays hidden behind one dim line while it runs
        // (pi's collapsed thinking block); the trace stream carries the
        // full text for `--raw` readers who want it.
        if let Some(reasoning) = self.live.get("reasoning")
            && reasoning.trim().len() > 0
        {
            lines.push("~ Thinking…".to_string());
        }
        if let Some(args) = self.live.get("arguments") {
            lines.push(one_line(args, 200));
        }
        let mut kinds: Vec<&str> = self.live.keys().map(String::as_str).collect();
        kinds.sort_unstable();
        for kind in kinds {
            if matches!(kind, "text" | "reasoning" | "arguments") {
                continue;
            }
            lines.push(format!("{}: {}", kind, one_line(&self.live[kind], 160)));
        }
        lines
    }

    /// [`Span::summary_lines`] joined, for callers that want one text.
    pub fn detail_text(&self) -> String {
        self.summary_lines().join("\n")
    }
}

/// One line of `text`, trimmed and cut to `limit` characters with an
/// ellipsis. The old tail's `one_line`.
fn one_line(text: &str, limit: usize) -> String {
    let first = text.trim().lines().next().unwrap_or("").trim();
    if first.chars().count() <= limit {
        first.to_string()
    } else {
        let kept: String = first.chars().take(limit.saturating_sub(1)).collect();
        format!("{kept}…")
    }
}

/// A string value as one summary line: its first line (cut), with a
/// `(+N lines)` tail when it ran longer — never a JSON-escaped blob.
fn value_line(key: &str, value: &str) -> String {
    let lines: Vec<&str> = value.lines().collect();
    let first = lines.first().map(|l| l.trim()).unwrap_or("");
    let mut text = if first.chars().count() > 160 {
        let kept: String = first.chars().take(159).collect();
        format!("{kept}…")
    } else {
        first.to_string()
    };
    if lines.len() > 1 {
        text.push_str(&format!("  (+{} lines)", lines.len() - 1));
    }
    text = text.trim().to_string();
    if key == "text" {
        format!("\"{text}\"")
    } else {
        text
    }
}

/// A tool call's arguments as readable lines, read from its JSON and
/// never shown as a raw blob: each tool's telling keys (the old tail's
/// table), inline keys bare, `text` quoted.
fn summarize_args(tool: &str, raw: &str) -> Vec<String> {
    const ARG_KEYS: &[(&str, &[&str])] = &[
        ("bash", &["command"]),
        ("screen", &["command"]),
        ("read", &["path"]),
        ("write", &["path"]),
        ("edit", &["path"]),
        ("grep", &["pattern"]),
        ("find", &["pattern"]),
        ("send", &["text", "to"]),
        ("react", &["emoji"]),
        ("task", &["action", "title"]),
        ("codemode", &["code"]),
        ("call", &["method", "path"]),
    ];
    const INLINE_KEYS: &[&str] = &["command", "code", "path", "pattern", "title"];
    let parsed: Option<Value> = serde_json::from_str(raw).ok();
    let Some(args) = parsed.as_ref().and_then(Value::as_object) else {
        return raw.lines().take(3).map(str::to_string).collect();
    };
    let mut parts: Vec<String> = Vec::new();
    if let Some(keys) = ARG_KEYS
        .iter()
        .find(|(name, _)| *name == tool)
        .map(|(_, keys)| *keys)
    {
        for key in keys {
            let Some(val) = args.get(*key) else { continue };
            match val {
                Value::String(text) => {
                    let line = value_line(key, text);
                    if key == &"command" {
                        parts.push(format!("$ {line}"));
                    } else if key == &"text" || INLINE_KEYS.contains(key) {
                        parts.push(line);
                    } else {
                        parts.push(format!("{key}={line}"));
                    }
                }
                other => parts.push(format!("{key}={}", one_line(&other.to_string(), 80))),
            }
        }
    }
    if parts.is_empty() {
        for (key, val) in args {
            let scalar = match val {
                Value::String(text) => Some(one_line(text, 60)),
                Value::Number(n) => Some(n.to_string()),
                Value::Bool(b) => Some(b.to_string()),
                _ => None,
            };
            if let Some(scalar) = scalar.filter(|s| !s.is_empty()) {
                parts.push(format!("{key}={scalar}"));
                if parts.len() >= 2 {
                    break;
                }
            }
        }
    }
    parts
}

fn human_bytes(n: i64) -> String {
    let n = n.max(0) as f64;
    if n < 1024.0 {
        format!("{} B", n as i64)
    } else if n < 1024.0 * 1024.0 {
        format!("{:.1} KiB", n / 1024.0)
    } else if n < 1024.0 * 1024.0 * 1024.0 {
        format!("{:.1} MiB", n / (1024.0 * 1024.0))
    } else {
        format!("{:.1} GiB", n / (1024.0 * 1024.0 * 1024.0))
    }
}

/// A finished span's attributes as readable lines, by span kind.
/// Shared by the transcript's tool cards and the line stream
/// (`trace::human_lines`).
pub fn finished_summary(name: &str, attributes: &Value) -> Vec<String> {
    let Some(attrs) = attributes.as_object() else {
        return Vec::new();
    };
    let text_of = |key: &str| attrs.get(key).and_then(Value::as_str);
    match name {
        "tool.call" => {
            let mut lines = Vec::new();
            let tool = text_of("tool.name").unwrap_or("");
            if let Some(raw_args) = text_of("tool.args") {
                lines.extend(summarize_args(tool, raw_args));
            }
            let failed = attrs
                .get("tool.result")
                .and_then(Value::as_str)
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|result| {
                    result
                        .get("exitCode")
                        .and_then(Value::as_i64)
                        .is_some_and(|code| code != 0)
                });
            if let Some(raw_result) = text_of("tool.result") {
                if let Ok(result) = serde_json::from_str::<Value>(raw_result) {
                    if let Some(output) = result.get("output").and_then(Value::as_str) {
                        // Collapsed preview, like pi's: first 10 lines
                        // (last 10 on error, where the tail matters).
                        let out_lines: Vec<&str> = output.lines().collect();
                        let kept: Vec<&str> = if failed && out_lines.len() > 10 {
                            out_lines[out_lines.len() - 10..].to_vec()
                        } else {
                            out_lines.iter().take(10).copied().collect()
                        };
                        lines.extend(kept.iter().map(|l| one_line(l, 200)));
                        if !failed && out_lines.len() > 10 {
                            lines.push(format!("… (+{} lines)", out_lines.len() - 10));
                        }
                    }
                    let mut bits = Vec::new();
                    if let Some(code) = result.get("exitCode").and_then(Value::as_i64) {
                        bits.push(format!("exit {code}"));
                    }
                    if let Some(bytes) = attrs.get("tool.bytes").and_then(Value::as_i64) {
                        bits.push(human_bytes(bytes));
                    }
                    if !bits.is_empty() {
                        lines.push(bits.join(" · "));
                    }
                }
            }
            if lines.is_empty() {
                generic_summary(attrs)
            } else {
                lines
            }
        }
        "model.call" => {
            let mut lines = Vec::new();
            if let Some(reply) = text_of("model.reply") {
                if reply.trim_start().starts_with("[tool calls:") {
                    lines.push(one_line(reply, 200));
                } else {
                    lines.extend(reply.lines().take(6).map(|l| one_line(l, 200)));
                }
            }
            let tokens_in = attrs.get("model.tokens.in");
            let tokens_out = attrs.get("model.tokens.out");
            if tokens_in.is_some() || tokens_out.is_some() {
                lines.push(format!(
                    "{} in · {} out tok",
                    tokens_in
                        .map(Value::to_string)
                        .unwrap_or_else(|| "?".into()),
                    tokens_out
                        .map(Value::to_string)
                        .unwrap_or_else(|| "?".into())
                ));
            }
            if lines.is_empty() {
                generic_summary(attrs)
            } else {
                lines
            }
        }
        "turn" => {
            let mut lines = Vec::new();
            if let Some(outcome) = text_of("turn.outcome")
                && outcome != "done"
            {
                lines.push(format!("outcome: {outcome}"));
            }
            if let Some(answer) = text_of("turn.answer") {
                lines.extend(answer.lines().take(8).map(|l| one_line(l, 200)));
            }
            if lines.is_empty() {
                generic_summary(attrs)
            } else {
                lines
            }
        }
        _ => generic_summary(attrs),
    }
}

/// Any other span: `key: value` lines, strings unwrapped to their
/// first line, durations skipped (the span line already shows them).
fn generic_summary(attrs: &serde_json::Map<String, Value>) -> Vec<String> {
    let mut keys: Vec<&str> = attrs.keys().map(String::as_str).collect();
    keys.sort_unstable();
    let mut lines = Vec::new();
    for key in keys {
        if key.ends_with(".ms") {
            continue;
        }
        let value = match &attrs[key] {
            Value::String(text) => value_line(key, text),
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Null => continue,
            other => one_line(&other.to_string(), 120),
        };
        if value.is_empty() {
            continue;
        }
        lines.push(format!("{key}: {value}"));
    }
    lines
}

/// What a span is in the transcript view: the chat-shaped blocks a session
/// view is made of, versus the plumbing spans that collapse to one line.
/// Pi's session view is the model — a user message, assistant prose with
/// tool-call cards inline, and nothing else at full size. Depth and
/// parentage do not survive into the transcript: order is chronological.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKind {
    /// An incoming message (`arrival`): the user's text.
    User,
    /// A model reply (`model.call`): streamed text while it runs, the
    /// stored reply once finished, reasoning collapsed behind a label.
    Assistant,
    /// A tool invocation (`tool.call`): a card — header, capped output.
    Tool,
    /// Everything else (intake, judge, turn, wake, …): one muted line.
    System,
}

impl Span {
    /// This span's transcript kind, by name — the names are the bot's own
    /// span names (`channels.rs`, `tracing.rs`), so this stays a name match.
    pub fn block_kind(&self) -> BlockKind {
        match self.name.as_str() {
            "arrival" => BlockKind::User,
            "model.call" => BlockKind::Assistant,
            "tool.call" => BlockKind::Tool,
            _ => BlockKind::System,
        }
    }

    /// The text this block shows at full size, or `None` when the block is
    /// only its header line. A finished span reads its stored attributes;
    /// a running one streams what its deltas accumulated.
    pub fn block_text(&self) -> Option<String> {
        match self.block_kind() {
            BlockKind::User => {
                let text = self.attr_str("arrival.text")?;
                let text = text.trim();
                (!text.is_empty()).then(|| text.to_string())
            }
            BlockKind::Assistant => self.assistant_text(),
            BlockKind::Tool | BlockKind::System => None,
        }
    }

    fn assistant_text(&self) -> Option<String> {
        if self.finished {
            let reply = self.attr_str("model.reply")?;
            // Without a turn's own text the reply is only the call list;
            // the tool cards that follow say it better, so show nothing.
            let text = reply.split("\n[tool calls:").next().unwrap_or(reply).trim();
            return (!text.is_empty()).then(|| text.to_string());
        }
        let text = self.live.get("text")?.trim();
        (!text.is_empty()).then(|| text.to_string())
    }

    /// Whether this assistant block has reasoning to show behind its
    /// collapsed label: streamed reasoning while running, or the stored
    /// `model.reasoning` once finished.
    pub fn has_reasoning(&self) -> bool {
        if self.finished {
            self.attr_str("model.reasoning")
                .is_some_and(|text| !text.trim().is_empty())
        } else {
            self.live
                .get("reasoning")
                .is_some_and(|text| !text.trim().is_empty())
        }
    }

    fn attr_str(&self, key: &str) -> Option<&str> {
        self.attributes.get(key).and_then(Value::as_str)
    }
}

/// One visible span-tree row: the span, its depth, and whether its children
/// are showing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanRow {
    pub span_id: String,
    pub depth: usize,
    pub has_children: bool,
    pub collapsed: bool,
}

/// The visible span rows of an episode: roots first, children indented,
/// siblings in start order, a collapsed span's subtree hidden.
pub fn span_rows(episode: &Episode, collapsed: &HashSet<String>) -> Vec<SpanRow> {
    fn ordered<'a>(spans: &'a [Span], parent: Option<&str>) -> Vec<&'a Span> {
        let mut rows: Vec<&Span> = spans
            .iter()
            .filter(|span| {
                span.parent_id.as_deref() == parent
                    || (parent.is_none()
                        && span
                            .parent_id
                            .as_deref()
                            .is_some_and(|id| !spans.iter().any(|s| s.span_id == id)))
            })
            .collect();
        rows.sort_by_key(|span| parse_rfc3339_ms(&span.started_at).unwrap_or(i64::MIN));
        rows
    }
    fn walk(
        episode: &Episode,
        parent: Option<&str>,
        depth: usize,
        collapsed: &HashSet<String>,
        out: &mut Vec<SpanRow>,
    ) {
        for span in ordered(&episode.spans, parent) {
            let children = ordered(&episode.spans, Some(&span.span_id));
            let is_collapsed = collapsed.contains(&span.span_id);
            out.push(SpanRow {
                span_id: span.span_id.clone(),
                depth,
                has_children: !children.is_empty(),
                collapsed: is_collapsed && !children.is_empty(),
            });
            if !is_collapsed {
                walk(episode, Some(&span.span_id), depth + 1, collapsed, out);
            }
        }
    }
    let mut rows = Vec::new();
    walk(episode, None, 0, collapsed, &mut rows);
    rows
}

/// The episode's spans as a transcript reads them: every span once, in
/// start order, flat. Parentage is deliberately dropped — a session view
/// is a sequence of messages and tool calls, not a tree — so a child that
/// finished before its parent still lands where it started. Spans with no
/// parseable start keep arrival order at the head, as [`span_rows`]'s
/// orphan rule treats them.
pub fn transcript_spans(episode: &Episode) -> Vec<&Span> {
    let mut spans: Vec<&Span> = episode.spans.iter().collect();
    spans.sort_by_key(|span| parse_rfc3339_ms(&span.started_at).unwrap_or(i64::MIN));
    spans
}

/// Every episode seen, in arrival order — the endpoint replays oldest
/// first, then tails live ones, so this is chronological.
#[derive(Debug, Default)]
pub struct TraceStore {
    episodes: Vec<Episode>,
    by_trace: HashMap<String, usize>,
}

impl TraceStore {
    /// Fold one decoded event into the store. `kind` is the frame's event
    /// name; `body` its JSON data. Unknown kinds are ignored.
    pub fn apply(&mut self, kind: &str, body: &Value) {
        match kind {
            "trace.created" | "episode_started" => self.created(body),
            "span.started" => self.span_frame(body, false),
            "span.finished" => self.span_frame(body, true),
            "trace.finished" | "trace.failed" | "episode_finished" | "episode_failed" => {
                self.episode_ended(kind, body)
            }
            "model.delta" => self.delta(body),
            _ => {}
        }
    }

    /// The episodes, oldest first.
    pub fn episodes(&self) -> &[Episode] {
        &self.episodes
    }

    /// How many spans every episode holds, running ones included.
    pub fn span_count(&self) -> usize {
        self.episodes
            .iter()
            .map(|episode| episode.spans.len())
            .sum()
    }

    /// The slot of the one episode any of `keys` names, binding every key
    /// to it. `keys` carries a frame's ids together — the top-level tracer
    /// `trace_id` and the trace row's `id` (`trace:<ulid>`) — so a created
    /// frame binds the row id live span frames will never carry, and span
    /// or delta frames that arrived before their created frame (the tail
    /// joined mid-turn) find the episode their stub opened instead of a
    /// second one. When two keys already own different episodes (the
    /// created frame arrived keyed by row id alone, spans by tracer id
    /// alone, and only now a frame carrying both lands), the later
    /// episodes merge into the earliest — still one episode, spans kept.
    fn episode_slot(&mut self, keys: &[String]) -> usize {
        let mut found: Vec<usize> = Vec::new();
        for key in keys {
            if let Some(&at) = self.by_trace.get(key)
                && !found.contains(&at)
            {
                found.push(at);
            }
        }
        let target = match found.iter().min() {
            Some(&at) => at,
            None => {
                self.episodes.push(Episode::stub());
                self.episodes.len() - 1
            }
        };
        if found.len() > 1 {
            self.merge_episodes(target, &found);
        }
        for key in keys {
            self.by_trace.insert(key.clone(), target);
        }
        target
    }

    /// Fold every episode in `found` other than `target` into `target`,
    /// then drop them and re-point the id map past the holes. Header
    /// fields fill only what the target lacks (an ended episode's status
    /// and end win over a running shell's); spans move by id, a finished
    /// copy winning over a running one.
    fn merge_episodes(&mut self, target: usize, found: &[usize]) {
        let mut removed: Vec<usize> = found.iter().copied().filter(|at| *at != target).collect();
        removed.sort_unstable();
        removed.dedup();
        for &other_at in &removed {
            let Episode {
                name,
                conversation,
                status,
                started_at,
                ended_at,
                spans,
            } = self.episodes[other_at].clone();
            let other_ended = ended_at.is_some();
            let episode = &mut self.episodes[target];
            if episode.name.is_empty() {
                episode.name = name;
            }
            if episode.conversation.is_none() {
                episode.conversation = conversation;
            }
            if episode.started_at.is_empty() {
                episode.started_at = started_at;
            }
            if episode.status.is_empty() {
                episode.status = status.clone();
            }
            if !episode.ended() && other_ended {
                episode.status = status;
                episode.ended_at = ended_at;
            }
            for span in spans {
                match episode.spans.iter().position(|s| s.span_id == span.span_id) {
                    Some(at) => merge_span(&mut episode.spans[at], span),
                    None => episode.spans.push(span),
                }
            }
        }
        for &at in removed.iter().rev() {
            self.episodes.remove(at);
        }
        for slot in self.by_trace.values_mut() {
            *slot -= removed.iter().filter(|&&at| at < *slot).count();
        }
    }

    fn created(&mut self, body: &Value) {
        let trace = child(body, "trace");
        let keys = trace_keys(body, trace);
        if keys.is_empty() {
            return;
        }
        let at = self.episode_slot(&keys);
        let episode = &mut self.episodes[at];
        if let Some(name) = str_of(trace, "name") {
            episode.name = name;
        }
        if let Some(conversation) = str_of(trace, "conversation") {
            episode.conversation = Some(conversation);
        }
        if let Some(started_at) = str_of(trace, "started_at") {
            episode.started_at = started_at;
        }
        // A replayed opening landing after the live finish must not
        // un-end the episode or downgrade its status back to unset.
        if !episode.ended() {
            if let Some(status) = str_of(trace, "status") {
                episode.status = status;
            }
            episode.ended_at = str_of(trace, "ended_at");
        }
    }

    fn episode_ended(&mut self, kind: &str, body: &Value) {
        let trace = child(body, "trace");
        let keys = trace_keys(body, trace);
        if keys.is_empty() {
            return;
        }
        let at = self.episode_slot(&keys);
        let episode = &mut self.episodes[at];
        if let Some(name) = str_of(trace, "name") {
            episode.name = name;
        }
        if let Some(conversation) = str_of(trace, "conversation") {
            episode.conversation = Some(conversation);
        }
        if episode.started_at.is_empty()
            && let Some(started_at) = str_of(trace, "started_at")
        {
            episode.started_at = started_at;
        }
        let failed = matches!(kind, "trace.failed" | "episode_failed");
        episode.status = str_of(trace, "status").unwrap_or_else(|| {
            if failed {
                "error".to_string()
            } else {
                "ok".to_string()
            }
        });
        if let Some(ended_at) = str_of(trace, "ended_at") {
            episode.ended_at = Some(ended_at);
        }
    }

    fn span_frame(&mut self, body: &Value, finished: bool) {
        let (Some(trace_id), Some(span_id)) = (str_of(body, "trace_id"), str_of(body, "span_id"))
        else {
            return;
        };
        let span_body = child(body, "span");
        // An explicit null parent names the root span, whose name is the
        // episode's: a tail that joined mid-turn, before the created
        // frame, still gets a named header from its first span.
        let is_root = span_body.get("parent_id").is_some_and(Value::is_null);
        let at = self.episode_slot(&[trace_id]);
        let episode = &mut self.episodes[at];
        let span_at = match episode
            .spans
            .iter()
            .position(|span| span.span_id == span_id)
        {
            Some(at) => at,
            None => {
                episode.spans.push(Span::stub(&span_id));
                episode.spans.len() - 1
            }
        };
        update_span(&mut episode.spans[span_at], span_body, finished);
        if is_root {
            let span = &episode.spans[span_at];
            if episode.name.is_empty() {
                episode.name = span.name.clone();
            }
            if episode.started_at.is_empty() {
                episode.started_at = span.started_at.clone();
            }
        }
    }

    fn delta(&mut self, body: &Value) {
        let (Some(trace_id), Some(span_id)) = (str_of(body, "trace_id"), str_of(body, "span_id"))
        else {
            return;
        };
        let at = self.episode_slot(&[trace_id]);
        let episode = &mut self.episodes[at];
        if episode.name.is_empty()
            && let Some(name) = str_of(body, "episode_name")
        {
            episode.name = name;
        }
        if episode.span(&span_id).is_none() {
            // A delta for a span whose start was missed (the tail joined
            // mid-turn): a stub named from the frame, so the text has a home.
            let mut span = Span::stub(&span_id);
            span.name = str_of(body, "span_name").unwrap_or_default();
            episode.spans.push(span);
        }
        let Some(span) = episode.span_mut(&span_id) else {
            return;
        };
        if span.finished {
            // The finished frame's stored attributes already say what this
            // span did; late deltas would only muddy them.
            return;
        }
        let delta = child(body, "delta");
        let Some(text) = str_of(delta, "text") else {
            return;
        };
        let kind = str_of(delta, "kind").unwrap_or_else(|| "text".to_string());
        span.live.entry(kind).or_default().push_str(&text);
    }
}

/// Every id a created/finished frame names for its trace, tracer id
/// first: the top-level `trace_id` every frame carries, then the trace
/// row's `id` (and a `trace_id` inside the row, when a sender puts the
/// binding there). Empty when the frame names no trace at all.
fn trace_keys(body: &Value, trace: &Value) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    for key in [
        str_of(body, "trace_id"),
        str_of(trace, "id"),
        str_of(trace, "trace_id"),
    ] {
        if let Some(key) = key
            && !keys.contains(&key)
        {
            keys.push(key);
        }
    }
    keys
}

/// Fold `incoming` into `existing` (the same span seen under two episode
/// stubs being merged): identity gaps fill, live text yields to a
/// finished copy, and two running copies keep the first one's deltas.
fn merge_span(existing: &mut Span, incoming: Span) {
    if incoming.finished && !existing.finished {
        *existing = incoming;
        return;
    }
    if existing.name.is_empty() {
        existing.name = incoming.name;
    }
    if existing.parent_id.is_none() {
        existing.parent_id = incoming.parent_id;
    }
    if existing.status.is_empty() || existing.status == "unset" {
        existing.status = incoming.status;
    }
    if existing.error.is_none() {
        existing.error = incoming.error;
    }
    if existing.started_at.is_empty() {
        existing.started_at = incoming.started_at;
    }
    if existing.ended_at.is_none() {
        existing.ended_at = incoming.ended_at;
    }
    if existing.attributes == Value::Object(Default::default()) {
        existing.attributes = incoming.attributes;
    }
    if existing.live.is_empty() {
        existing.live = incoming.live;
    }
}

fn update_span(span: &mut Span, body: &Value, finished: bool) {
    if span.finished && !finished {
        // A started frame landing after the finish — the replay/live
        // boundary handing the same span twice — must not downgrade the
        // finished frame's authoritative attributes and status; it may
        // only fill identity the finish somehow lacked.
        if span.name.is_empty()
            && let Some(name) = str_of(body, "name")
        {
            span.name = name;
        }
        if span.parent_id.is_none()
            && let Some(parent) = str_of(body, "parent_id")
        {
            span.parent_id = Some(parent);
        }
        if span.started_at.is_empty()
            && let Some(started_at) = str_of(body, "started_at")
        {
            span.started_at = started_at;
        }
        return;
    }
    if let Some(name) = str_of(body, "name") {
        span.name = name;
    }
    if let Some(parent) = str_of(body, "parent_id") {
        span.parent_id = Some(parent);
    }
    if let Some(status) = str_of(body, "status") {
        span.status = status;
    }
    span.error = str_of(body, "error");
    if let Some(started_at) = str_of(body, "started_at") {
        span.started_at = started_at;
    }
    if let Some(ended_at) = str_of(body, "ended_at") {
        span.ended_at = Some(ended_at);
    }
    if finished {
        span.finished = true;
        // The finished frame carries the span's stored attributes whole;
        // they replace whatever the worker kept mid-flight.
        span.attributes = body
            .get("attributes")
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default()));
    } else if let Some(attributes) = body.get("attributes") {
        span.attributes = attributes.clone();
    }
}

fn child<'a>(value: &'a Value, key: &str) -> &'a Value {
    value.get(key).unwrap_or(&NULL)
}

fn str_of(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

/// Milliseconds between two RFC3339 instants, when both parse.
pub fn duration_between(start: &str, end: &str) -> Option<i64> {
    Some(parse_rfc3339_ms(end)? - parse_rfc3339_ms(start)?)
}

/// An RFC3339 instant as epoch milliseconds: `YYYY-MM-DDThh:mm:ss[.frac]`
/// with a `Z` or `±hh:mm` offset. `None` on anything else.
pub fn parse_rfc3339_ms(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 20 {
        return None;
    }
    let num =
        |at: usize, len: usize| -> Option<i64> { text.get(at..at + len)?.parse::<i64>().ok() };
    let year = num(0, 4)?;
    if bytes.get(4) != Some(&b'-') || bytes.get(7) != Some(&b'-') {
        return None;
    }
    let month = num(5, 2)?;
    let day = num(8, 2)?;
    // 'T' or a space between date and time, as RFC3339's note allows.
    if !matches!(bytes.get(10), Some(b'T') | Some(b't') | Some(b' ')) {
        return None;
    }
    let hour = num(11, 2)?;
    let minute = num(14, 2)?;
    let second = num(17, 2)?;
    let mut rest = &text[19..];
    let mut millis: i64 = 0;
    if let Some(frac) = rest.strip_prefix('.') {
        let digits: String = frac.chars().take_while(|c| c.is_ascii_digit()).collect();
        if digits.is_empty() {
            return None;
        }
        let padded = format!("{digits:0<3}");
        millis = padded[..3].parse().ok()?;
        rest = &frac[digits.len()..];
    }
    let offset_ms: i64 = if rest == "Z" || rest == "z" {
        0
    } else if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) {
        let sign: i64 = if rest.starts_with('-') { -1 } else { 1 };
        let oh: i64 = rest[1..3].parse().ok()?;
        let om: i64 = rest[4..6].parse().ok()?;
        sign * (oh * 3_600_000 + om * 60_000)
    } else {
        return None;
    };
    let days = days_from_civil(year, month, day);
    Some((((days * 24 + hour) * 60 + minute) * 60 + second) * 1_000 + millis - offset_ms)
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = year - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// A millisecond span as a person reads it: `250ms`, `1.5s`, `2:05`.
pub fn format_duration(ms: i64) -> String {
    let ms = ms.max(0);
    if ms < 1_000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1_000.0)
    } else {
        format!("{}:{:02}", ms / 60_000, (ms / 1_000) % 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T0: &str = "2026-01-01T00:00:00Z";

    /// The one episode these sequences build.
    fn the_episode(store: &TraceStore) -> &Episode {
        &store.episodes()[0]
    }

    fn feed(store: &mut TraceStore, frames: Vec<Value>) {
        for frame in frames {
            let kind = frame["type"].as_str().expect("a kind").to_string();
            store.apply(&kind, &frame);
        }
    }

    #[test]
    fn a_lifecycle_folds_into_an_episode_with_a_span_tree() {
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t1","trace":{"id":"t1","name":"turn","conversation":"a2a:room","status":"unset","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t1","span_id":"s0","span":{"id":"s0","name":"turn","parent_id":null,"started_at":T0}}),
                json!({"type":"span.started","trace_id":"t1","span_id":"s1","span":{"id":"s1","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z"}}),
                json!({"type":"model.delta","trace_id":"t1","span_id":"s1","span_name":"model.call","delta":{"kind":"text","text":"Hel"}}),
                json!({"type":"model.delta","trace_id":"t1","span_id":"s1","span_name":"model.call","delta":{"kind":"text","text":"lo"}}),
            ],
        );
        let episode = the_episode(&store);
        let child = episode.span("s1").expect("the span");
        assert!(!child.finished);
        assert!(
            child.detail_text().contains("Hello"),
            "deltas accumulate while running: {}",
            child.detail_text()
        );

        feed(
            &mut store,
            vec![
                json!({"type":"span.finished","trace_id":"t1","span_id":"s1","span":{"id":"s1","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","status":"ok","attributes":{"reply":"Hello"}}}),
                json!({"type":"trace.finished","trace_id":"t1","trace":{"id":"t1","name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
            ],
        );
        let episode = the_episode(&store);
        let child = episode.span("s1").expect("the span");
        assert!(child.finished);
        assert_eq!(child.duration_ms(), Some(500));
        // The finished attributes replace the live delta buffer, shown
        // humanized (the reply as text, not a JSON blob).
        let detail = child.detail_text();
        assert!(detail.contains("Hello"), "{detail}");
        assert!(!detail.contains("\"reply\""), "{detail}");
        assert!(!detail.contains("text:"), "{detail}");
        assert_eq!(episode.duration_ms(), Some(700));
        assert!(episode.ended());

        let rows = span_rows(episode, &HashSet::new());
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].span_id.as_str(), rows[0].depth), ("s0", 0));
        assert_eq!((rows[1].span_id.as_str(), rows[1].depth), ("s1", 1));
        assert!(rows[0].has_children && !rows[0].collapsed);
    }

    #[test]
    fn the_transcript_is_flat_kinds_in_start_order() {
        // The regression this pins: the view used to print the span tree
        // indented by depth ("indentation hell") instead of a transcript.
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t5","trace":{"id":"t5","name":"turn","conversation":"discord:#1","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t5","span_id":"s0","span":{"id":"s0","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t5","span_id":"s1","span":{"id":"s1","name":"arrival","parent_id":"s0","started_at":"2026-01-01T00:00:00.010Z"}}),
                json!({"type":"span.finished","trace_id":"t5","span_id":"s1","span":{"id":"s1","name":"arrival","parent_id":"s0","started_at":"2026-01-01T00:00:00.010Z","ended_at":"2026-01-01T00:00:00.020Z","status":"ok","attributes":{"arrival.text":"why did the token die"}}}),
                json!({"type":"span.started","trace_id":"t5","span_id":"s2","span":{"id":"s2","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z"}}),
                json!({"type":"model.delta","trace_id":"t5","span_id":"s2","span_name":"model.call","delta":{"kind":"reasoning","text":"checking the log"}}),
                json!({"type":"model.delta","trace_id":"t5","span_id":"s2","span_name":"model.call","delta":{"kind":"text","text":"It died because JWT"}}),
                json!({"type":"span.started","trace_id":"t5","span_id":"s3","span":{"id":"s3","name":"tool.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.200Z"}}),
                json!({"type":"span.finished","trace_id":"t5","span_id":"s3","span":{"id":"s3","name":"tool.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.200Z","ended_at":"2026-01-01T00:00:00.300Z","status":"ok","attributes":{"tool.name":"bash","tool.args":"{\"command\":\"journalctl -u kaguya\"}","tool.result":"{\"output\":\"one line\",\"exitCode\":0}","tool.bytes":8}}}),
                json!({"type":"span.started","trace_id":"t5","span_id":"s4","span":{"id":"s4","name":"judge","parent_id":"s0","started_at":"2026-01-01T00:00:00.400Z"}}),
                json!({"type":"span.finished","trace_id":"t5","span_id":"s4","span":{"id":"s4","name":"judge","parent_id":"s0","started_at":"2026-01-01T00:00:00.400Z","ended_at":"2026-01-01T00:00:00.410Z","status":"ok","attributes":{"judge.decision":"woke","judge.respond_milli":750}}}),
            ],
        );
        let episode = the_episode(&store);
        let spans = transcript_spans(episode);
        let kinds: Vec<BlockKind> = spans.iter().map(|span| span.block_kind()).collect();
        assert_eq!(
            kinds,
            [
                BlockKind::System,
                BlockKind::User,
                BlockKind::Assistant,
                BlockKind::Tool,
                BlockKind::System,
            ],
            "flat, chronological, depth-free"
        );
        let arrival = episode.span("s1").expect("the arrival");
        assert_eq!(
            arrival.block_text().as_deref(),
            Some("why did the token die")
        );
        let model = episode.span("s2").expect("the model call");
        assert!(
            model.has_reasoning(),
            "streamed reasoning is behind the label"
        );
        assert_eq!(model.block_text().as_deref(), Some("It died because JWT"));
        let judge = episode.span("s4").expect("the judge");
        assert_eq!(judge.block_text(), None, "plumbing shows no full-size text");
    }

    #[test]
    fn a_failed_trace_ends_its_episode_as_failed() {
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t9","trace":{"id":"t9","name":"wake","started_at":T0}}),
                json!({"type":"trace.failed","trace_id":"t9","trace":{"id":"t9","name":"wake","status":"error","started_at":T0,"ended_at":"2026-01-01T00:00:01Z"}}),
            ],
        );
        let episode = the_episode(&store);
        assert_eq!(episode.status, "error");
        assert!(episode.ended());
        assert_eq!(episode.duration_ms(), Some(1_000));
    }

    #[test]
    fn a_child_may_finish_before_its_parent() {
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t2","trace":{"id":"t2","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t2","span_id":"root","span":{"id":"root","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t2","span_id":"kid","span":{"id":"kid","name":"tool.call","parent_id":"root","started_at":"2026-01-01T00:00:00.050Z"}}),
                // The child finishes while the parent is still running.
                json!({"type":"span.finished","trace_id":"t2","span_id":"kid","span":{"id":"kid","name":"tool.call","parent_id":"root","started_at":"2026-01-01T00:00:00.050Z","ended_at":"2026-01-01T00:00:00.250Z","status":"ok","attributes":{"result":"done"}}}),
            ],
        );
        let episode = the_episode(&store);
        assert!(episode.span("kid").expect("the child").finished);
        assert!(!episode.span("root").expect("the parent").finished);
        assert!(!episode.ended());

        feed(
            &mut store,
            vec![
                json!({"type":"span.finished","trace_id":"t2","span_id":"root","span":{"id":"root","name":"turn","started_at":T0,"ended_at":"2026-01-01T00:00:00.300Z","status":"ok","attributes":{}}}),
            ],
        );
        let episode = the_episode(&store);
        assert!(episode.span("root").expect("the parent").finished);
        assert_eq!(
            episode.span("kid").expect("the child").duration_ms(),
            Some(200)
        );
    }

    #[test]
    fn deltas_after_a_finish_are_dropped() {
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t3","trace":{"id":"t3","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t3","span_id":"s1","span":{"id":"s1","name":"model.call","started_at":T0}}),
                json!({"type":"span.finished","trace_id":"t3","span_id":"s1","span":{"id":"s1","name":"model.call","started_at":T0,"ended_at":"2026-01-01T00:00:00.400Z","status":"ok","attributes":{"reply":"stored"}}}),
                json!({"type":"model.delta","trace_id":"t3","span_id":"s1","delta":{"kind":"text","text":"late"}}),
            ],
        );
        let span = the_episode(&store).span("s1").expect("the span");
        assert!(span.detail_text().contains("stored"));
        assert!(
            !span.detail_text().contains("late"),
            "{}",
            span.detail_text()
        );
        assert_eq!(span.live.get("text").map(String::as_str), None);
    }

    #[test]
    fn a_collapsed_span_hides_its_subtree() {
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace_id":"t4","trace":{"id":"t4","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t4","span_id":"root","span":{"id":"root","name":"turn","started_at":T0}}),
                json!({"type":"span.started","trace_id":"t4","span_id":"a","span":{"id":"a","name":"model.call","parent_id":"root","started_at":"2026-01-01T00:00:00.010Z"}}),
                json!({"type":"span.started","trace_id":"t4","span_id":"b","span":{"id":"b","name":"tool.call","parent_id":"root","started_at":"2026-01-01T00:00:00.020Z"}}),
            ],
        );
        let episode = the_episode(&store);
        let collapsed: HashSet<String> = ["root".to_string()].into_iter().collect();
        let rows = span_rows(episode, &collapsed);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].collapsed && rows[0].has_children);
        // Expanded, siblings are in start order.
        let rows = span_rows(episode, &HashSet::new());
        let ids: Vec<&str> = rows.iter().map(|row| row.span_id.as_str()).collect();
        assert_eq!(ids, ["root", "a", "b"]);

        assert_eq!(store.span_count(), 3);
        assert_eq!(store.episodes().len(), 1);
    }

    // The wire's two ids for one trace, as the server sends them: the
    // top-level `trace_id` is the tracer's 32-hex id on every frame,
    // the trace row's `id` is the store's `trace:<ulid>` on the
    // created/finished frames. Keying created by the row id and spans
    // by the tracer id split one live trace into a `[run] … unset`
    // header episode and a separate span episode — the bug the tests
    // below pin.
    const TRACER_ID: &str = "18f1304d7508562718f1304d75085628";
    const ROW_ID: &str = "trace:1669zu15tm1aztaezmy4";
    const ROOT_SPAN: &str = "18f1304d75085629";
    const MODEL_SPAN: &str = "18f1304d7508562a";

    /// One finished turn as the store replay sends it (`trace.*` kinds).
    fn replay_sequence() -> Vec<Value> {
        vec![
            json!({"type":"trace.created","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"unset","started_at":T0,"ended_at":null}}),
            json!({"type":"span.started","trace_id":TRACER_ID,"span_id":ROOT_SPAN,"span":{"id":ROOT_SPAN,"name":"turn","parent_id":null,"status":"unset","started_at":T0,"ended_at":null}}),
            json!({"type":"span.started","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
            json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"ok","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","attributes":{"model.reply":"stored reply"}}}),
            json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":ROOT_SPAN,"span":{"id":ROOT_SPAN,"name":"turn","parent_id":null,"status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.650Z","attributes":{}}}),
            json!({"type":"trace.finished","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
        ]
    }

    /// The same turn as the live watcher pushes it (`episode_*` kinds
    /// plus deltas, all keyed by the tracer id).
    fn live_sequence() -> Vec<Value> {
        vec![
            json!({"type":"episode_started","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"unset","started_at":T0,"ended_at":null}}),
            json!({"type":"span.started","trace_id":TRACER_ID,"span_id":ROOT_SPAN,"span":{"id":ROOT_SPAN,"name":"turn","parent_id":null,"status":"unset","started_at":T0,"ended_at":null}}),
            json!({"type":"span.started","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
            json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"live "}}),
            json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"words"}}),
            json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"ok","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","attributes":{"model.reply":"live reply"}}}),
            json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":ROOT_SPAN,"span":{"id":ROOT_SPAN,"name":"turn","parent_id":null,"status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.650Z","attributes":{}}}),
            json!({"type":"episode_finished","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
        ]
    }

    #[test]
    fn live_episode_sequence_streams_into_one_episode() {
        // The reported bug, live end to end: `episode_started` opens a
        // trace whose row id differs from its tracer id, span and delta
        // frames carry only the tracer id, and `episode_finished`
        // closes it. Before the binding, the opening landed on a
        // separate `trace:<ulid>` episode (the floating `[run]` unset
        // header) and the spans on a tracer-id stub.
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"episode_started","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"unset","started_at":T0,"ended_at":null}}),
                json!({"type":"span.started","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
                json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"Hel"}}),
                json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"lo"}}),
            ],
        );
        assert_eq!(
            store.episodes().len(),
            1,
            "one episode, not a header shell plus a stub"
        );
        let episode = the_episode(&store);
        assert_eq!(episode.name, "turn");
        assert!(!episode.ended(), "still running");
        assert_eq!(episode.spans.len(), 1);
        let span = episode.span(MODEL_SPAN).expect("the streamed span");
        assert!(!span.finished);
        assert_eq!(
            span.block_text().as_deref(),
            Some("Hello"),
            "deltas stream into the open block"
        );

        feed(
            &mut store,
            vec![
                json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"ok","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","attributes":{"model.reply":"Hello stored"}}}),
                json!({"type":"episode_finished","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
            ],
        );
        assert_eq!(
            store.episodes().len(),
            1,
            "finishing settles the same episode in place"
        );
        let episode = the_episode(&store);
        assert!(episode.ended());
        assert_eq!(episode.status, "ok");
        assert_eq!(episode.duration_ms(), Some(700));
        assert_eq!(episode.spans.len(), 1);
        let span = episode.span(MODEL_SPAN).expect("the span");
        assert!(span.finished);
        assert_eq!(span.duration_ms(), Some(500));
        let detail = span.detail_text();
        assert!(detail.contains("Hello stored"), "{detail}");
    }

    #[test]
    fn replay_then_live_of_the_same_trace_collapse_to_one_episode() {
        // Live frames keyed by the tracer id arriving after a store
        // replay keyed (in its trace row) by `trace:<ulid>` must land
        // on the replayed episode, not open a second one.
        let mut store = TraceStore::default();
        feed(&mut store, replay_sequence());
        assert_eq!(store.episodes().len(), 1);
        feed(&mut store, live_sequence());
        assert_eq!(store.episodes().len(), 1, "no duplicate episode");
        let episode = the_episode(&store);
        assert_eq!(episode.spans.len(), 2, "no duplicate spans");
        assert!(episode.ended());
        assert_eq!(episode.status, "ok");
        let model = episode.span(MODEL_SPAN).expect("the model span");
        assert!(model.finished);
        assert!(
            model.detail_text().contains("live reply"),
            "the later finish wins: {}",
            model.detail_text()
        );
    }

    #[test]
    fn live_then_replay_of_the_same_trace_collapse_to_one_episode() {
        let mut store = TraceStore::default();
        feed(&mut store, live_sequence());
        assert_eq!(store.episodes().len(), 1);
        feed(&mut store, replay_sequence());
        assert_eq!(store.episodes().len(), 1, "no duplicate episode");
        let episode = the_episode(&store);
        assert_eq!(episode.spans.len(), 2, "no duplicate spans");
        assert!(episode.ended(), "the replayed opening must not un-end it");
        assert_eq!(episode.status, "ok");
        let model = episode.span(MODEL_SPAN).expect("the model span");
        assert!(model.finished);
        assert!(
            model.detail_text().contains("stored reply"),
            "the later finish wins: {}",
            model.detail_text()
        );
    }

    #[test]
    fn spans_before_their_episode_started_render_and_merge() {
        // The tail joined mid-turn: model frames keyed by the tracer id
        // arrive before any opening frame. Their stub renders (delta
        // text has a home, the root span names the episode), and the
        // opening frame then binds row id to tracer id on the same
        // episode instead of stranding the spans on a stub.
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"span.started","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
                json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"joined mid-turn"}}),
                json!({"type":"span.started","trace_id":TRACER_ID,"span_id":ROOT_SPAN,"span":{"id":ROOT_SPAN,"name":"turn","parent_id":null,"status":"unset","started_at":T0,"ended_at":null}}),
            ],
        );
        assert_eq!(store.episodes().len(), 1);
        let episode = the_episode(&store);
        assert_eq!(episode.name, "turn", "the root span names the stub");
        assert!(!episode.ended());
        let model = episode.span(MODEL_SPAN).expect("the mid-turn span");
        assert_eq!(model.block_text().as_deref(), Some("joined mid-turn"));

        feed(
            &mut store,
            vec![
                json!({"type":"episode_started","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"unset","started_at":T0,"ended_at":null}}),
                json!({"type":"span.finished","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"ok","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","attributes":{"model.reply":"joined mid-turn"}}}),
                json!({"type":"episode_finished","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
            ],
        );
        assert_eq!(
            store.episodes().len(),
            1,
            "the opening merged into the stub, not beside it"
        );
        let episode = the_episode(&store);
        assert_eq!(episode.conversation.as_deref(), Some("a2a:room"));
        assert!(episode.ended());
        assert_eq!(episode.spans.len(), 2);
        assert!(episode.span(MODEL_SPAN).expect("the span").finished);
    }

    #[test]
    fn row_only_opening_and_tracer_only_spans_merge_on_a_frame_carrying_both_ids() {
        // The split at its worst: an opening keyed by the row id alone
        // and spans keyed by the tracer id alone open two episodes;
        // the finished frame carrying both ids folds them into one.
        let mut store = TraceStore::default();
        feed(
            &mut store,
            vec![
                json!({"type":"trace.created","trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"unset","started_at":T0}}),
                json!({"type":"span.started","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span":{"id":MODEL_SPAN,"name":"model.call","parent_id":ROOT_SPAN,"status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
                json!({"type":"model.delta","trace_id":TRACER_ID,"span_id":MODEL_SPAN,"span_name":"model.call","delta":{"kind":"text","text":"split"}}),
            ],
        );
        assert_eq!(
            store.episodes().len(),
            2,
            "the pre-bind split the bug produced"
        );
        feed(
            &mut store,
            vec![
                json!({"type":"trace.finished","trace_id":TRACER_ID,"trace":{"id":ROW_ID,"name":"turn","conversation":"a2a:room","status":"ok","started_at":T0,"ended_at":"2026-01-01T00:00:00.700Z"}}),
            ],
        );
        assert_eq!(store.episodes().len(), 1, "merged into one episode");
        let episode = the_episode(&store);
        assert_eq!(episode.name, "turn");
        assert_eq!(episode.conversation.as_deref(), Some("a2a:room"));
        assert!(episode.ended());
        assert_eq!(episode.spans.len(), 1);
        assert_eq!(
            episode
                .span(MODEL_SPAN)
                .expect("the span")
                .block_text()
                .as_deref(),
            Some("split")
        );
    }

    #[test]
    fn instants_parse_with_offsets_and_fractions() {
        assert_eq!(
            parse_rfc3339_ms("2026-01-01T00:00:00Z"),
            parse_rfc3339_ms("2026-01-01T02:00:00+02:00")
        );
        assert_eq!(
            parse_rfc3339_ms("2026-01-01T00:00:00.250Z").unwrap() - parse_rfc3339_ms(T0).unwrap(),
            250
        );
        assert_eq!(parse_rfc3339_ms("not a time"), None);
        assert_eq!(duration_between(T0, "2026-01-01T00:01:30Z"), Some(90_000));
        assert_eq!(format_duration(250), "250ms");
        assert_eq!(format_duration(1_500), "1.5s");
        assert_eq!(format_duration(125_000), "2:05");
    }
}
