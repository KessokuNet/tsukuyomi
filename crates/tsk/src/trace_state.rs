//! The trace TUI's state: decoded `/trace` events folded into episodes and
//! span trees. Rendering reads this and never writes it; the loop feeds it
//! one event at a time. That separation is what makes the folding testable
//! without a terminal.
//!
//! Events are the endpoint's frames (`platforms/trace.rs`): `trace.created`,
//! `span.started`, `span.finished`, `trace.finished`, `trace.failed`, and
//! live-only `model.delta`. A span's finished frame carries its stored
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

    /// What the detail pane shows: a finished span's stored attributes as
    /// JSON; a running span's accumulated deltas, by kind; else whichever
    /// exists, else a placeholder saying so.
    pub fn detail_text(&self) -> String {
        if self.finished {
            if self
                .attributes
                .as_object()
                .is_some_and(|attrs| !attrs.is_empty())
            {
                return pretty(&self.attributes);
            }
            return "(no attributes)".to_string();
        }
        if !self.live.is_empty() {
            // Text and reasoning first (the kinds a reader looks for), the
            // rest in name order so the pane is stable between redraws.
            let mut kinds: Vec<&str> = self.live.keys().map(String::as_str).collect();
            kinds.sort_by_key(|kind| match *kind {
                "text" => (0, *kind),
                "reasoning" => (1, *kind),
                "arguments" => (2, *kind),
                other => (3, other),
            });
            return kinds
                .into_iter()
                .map(|kind| format!("{kind}:\n{}", self.live[kind]))
                .collect::<Vec<_>>()
                .join("\n\n");
        }
        if self
            .attributes
            .as_object()
            .is_some_and(|attrs| !attrs.is_empty())
        {
            return pretty(&self.attributes);
        }
        "(running — nothing streamed into this span yet)".to_string()
    }
}

fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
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
            "trace.created" => self.created(body),
            "span.started" => self.span_frame(body, false),
            "span.finished" => self.span_frame(body, true),
            "trace.finished" | "trace.failed" => self.episode_ended(kind, body),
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

    fn episode_mut(&mut self, trace_id: &str) -> &mut Episode {
        let at = *self
            .by_trace
            .entry(trace_id.to_string())
            .or_insert_with(|| {
                self.episodes.push(Episode::stub());
                self.episodes.len() - 1
            });
        &mut self.episodes[at]
    }

    fn created(&mut self, body: &Value) {
        let trace = child(body, "trace");
        let Some(trace_id) = str_of(trace, "id") else {
            return;
        };
        let episode = self.episode_mut(&trace_id);
        episode.name = str_of(trace, "name").unwrap_or_default();
        episode.conversation = str_of(trace, "conversation");
        episode.status = str_of(trace, "status").unwrap_or_default();
        episode.started_at = str_of(trace, "started_at").unwrap_or_default();
        episode.ended_at = str_of(trace, "ended_at");
    }

    fn episode_ended(&mut self, kind: &str, body: &Value) {
        let trace = child(body, "trace");
        let Some(trace_id) = str_of(body, "trace_id").or_else(|| str_of(trace, "id")) else {
            return;
        };
        let episode = self.episode_mut(&trace_id);
        if let Some(name) = str_of(trace, "name") {
            episode.name = name;
        }
        if let Some(conversation) = str_of(trace, "conversation") {
            episode.conversation = Some(conversation);
        }
        episode.status = str_of(trace, "status").unwrap_or_else(|| {
            if kind == "trace.failed" {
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
        let episode = self.episode_mut(&trace_id);
        let at = match episode.span_mut(&span_id) {
            Some(span) => {
                update_span(span, span_body, finished);
                return;
            }
            None => {
                episode.spans.push(Span::stub(&span_id));
                episode.spans.len() - 1
            }
        };
        let span = &mut episode.spans[at];
        update_span(span, span_body, finished);
    }

    fn delta(&mut self, body: &Value) {
        let (Some(trace_id), Some(span_id)) = (str_of(body, "trace_id"), str_of(body, "span_id"))
        else {
            return;
        };
        let episode = self.episode_mut(&trace_id);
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

fn update_span(span: &mut Span, body: &Value, finished: bool) {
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
        // The finished attributes replace the live delta buffer.
        let detail = child.detail_text();
        assert!(detail.contains("\"reply\""), "{detail}");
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
