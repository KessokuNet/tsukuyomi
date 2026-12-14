//! Reading `/trace`: server-sent events in, one line out per event.
//!
//! The stream is the bot's own debug wire (`platforms/trace.rs`): named,
//! sequenced frames — `event:` a kind (`trace.created`, `span.started`,
//! `span.finished`, `trace.finished`, `trace.failed`, live-only
//! `model.delta`), `data:` its JSON body — with comment keepalives between.
//! This module owns only the client half: splitting a byte stream into
//! frames however the chunks fall, and folding one frame's body into the
//! single human line `tsk trace` prints by default. `--raw` skips the
//! folding and prints the data payload untouched.

use serde_json::Value;

use crate::trace_state::finished_summary;

/// One SSE frame: its `event:` name when it carried one, and its `data:`
/// payload (multiple `data:` lines joined by a newline, as SSE defines).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub event: Option<String>,
    pub data: String,
}

/// Incremental SSE splitter: `feed` text as it arrives, get the frames it
/// completed; `finish` flushes a last frame the stream ended inside.
/// Comment lines (keepalives) and field lines this client does not read
/// (`id:`, `retry:`) are consumed and dropped.
#[derive(Debug, Default)]
pub struct Sse {
    buffer: String,
    event: Option<String>,
    data: Vec<String>,
}

impl Sse {
    /// Feed one chunk; returns every frame it completes.
    pub fn feed(&mut self, chunk: &str) -> Vec<Frame> {
        self.buffer.push_str(chunk);
        let mut frames = Vec::new();
        while let Some(end) = frame_end(&self.buffer) {
            let block: String = self.buffer.drain(..end).collect();
            if let Some(frame) = self.take(block) {
                frames.push(frame);
            }
        }
        frames
    }

    /// Flush whatever a stream that ended mid-frame leaves: a frame whose
    /// data was read but whose blank line never came.
    pub fn finish(&mut self) -> Vec<Frame> {
        let mut frames = self.feed("\n\n");
        if !self.buffer.trim().is_empty() || self.has_data() {
            let block: String = std::mem::take(&mut self.buffer);
            if let Some(frame) = self.take(block) {
                frames.push(frame);
            }
        }
        frames
    }

    fn has_data(&self) -> bool {
        self.event.is_some() || !self.data.is_empty()
    }

    /// One blank-line-terminated block as a frame, or `None` for a block
    /// with neither an event nor data (a keepalive comment).
    fn take(&mut self, block: String) -> Option<Frame> {
        let mut event = self.event.take();
        let mut data = std::mem::take(&mut self.data);
        for line in block.lines() {
            let line = line.strip_suffix('\r').unwrap_or(line);
            if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.trim().to_string());
            } else if let Some(value) = line.strip_prefix("data:") {
                data.push(value.strip_prefix(' ').unwrap_or(value).to_string());
            }
            // `:` comments and other fields are not read.
        }
        if event.is_none() && data.is_empty() {
            return None;
        }
        Some(Frame {
            event,
            data: data.join("\n"),
        })
    }
}

/// Where the next complete frame ends in `buffer`, just past its blank
/// line. Handles LF and CRLF separators.
fn frame_end(buffer: &str) -> Option<usize> {
    if let Some(at) = buffer.find("\n\n") {
        return Some(at + 2);
    }
    if let Some(at) = buffer.find("\r\n\r\n") {
        return Some(at + 4);
    }
    if let Some(at) = buffer.find("\n\r\n") {
        return Some(at + 3);
    }
    None
}

/// One frame as the human line `tsk trace` prints: the event name, the
/// trace or span it names, and the conversation when the frame carries
/// one — `trace.created turn conversation=a2a:room`,
/// `span.started model.call`, `model.delta model.call text`. A body that
/// is not JSON, or names nothing, still gets its event name.
pub fn human_line(frame: &Frame) -> String {
    let body: Value = serde_json::from_str(&frame.data).unwrap_or(Value::Null);
    let kind = frame
        .event
        .clone()
        .filter(|kind| !kind.is_empty())
        .or_else(|| string_of(&body, "type"))
        .unwrap_or_else(|| "event".to_string());
    let name = string_of(body.get("trace").unwrap_or(&Value::Null), "name")
        .or_else(|| string_of(body.get("span").unwrap_or(&Value::Null), "name"))
        .or_else(|| string_of(&body, "span_name"))
        .or_else(|| string_of(&body, "episode_name"));
    let conversation = string_of(body.get("trace").unwrap_or(&Value::Null), "conversation")
        .or_else(|| string_of(&body, "conversation"));
    let is_delta = kind == "model.delta";
    let mut parts = vec![kind];
    if let Some(name) = name {
        parts.push(name);
    }
    if is_delta
        && let Some(delta_kind) = string_of(body.get("delta").unwrap_or(&Value::Null), "kind")
    {
        parts.push(delta_kind);
    }
    if let Some(conversation) = conversation {
        parts.push(format!("conversation={conversation}"));
    }
    if let Some(error) = string_of(body.get("span").unwrap_or(&Value::Null), "error")
        && !error.trim().is_empty()
    {
        parts.push(format!("error={error}"));
    }
    parts.join(" ")
}

/// [`human_line`] plus, for a finished span, its readable summary
/// indented beneath the head line — the same per-span detail the
/// waterfall shows, in line mode.
pub fn human_lines(frame: &Frame) -> Vec<String> {
    let mut lines = vec![human_line(frame)];
    let body: Value = serde_json::from_str(&frame.data).unwrap_or(Value::Null);
    let kind = frame
        .event
        .clone()
        .filter(|kind| !kind.is_empty())
        .or_else(|| string_of(&body, "type"));
    if kind.as_deref() == Some("span.finished") {
        if let Some(span) = body.get("span") {
            let name = string_of(span, "name").unwrap_or_default();
            let attrs = span.get("attributes").cloned().unwrap_or(Value::Null);
            for line in finished_summary(&name, &attrs) {
                lines.push(format!("  {line}"));
            }
        }
    }
    lines
}

fn string_of(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn frames_split_however_the_chunks_fall() {
        let mut sse = Sse::default();
        assert!(sse.feed("event: trace.cre").is_empty());
        let frames = sse.feed(
            "ated\ndata: {\"type\":\"trace.created\",\"trace\":{\"name\":\"turn\"}}\n\ndata: second\n",
        );
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].event.as_deref(), Some("trace.created"));
        // The trailing partial frame arrives on finish.
        let frames = sse.finish();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, "second");
    }

    #[test]
    fn keepalives_and_crlf_are_consumed() {
        let mut sse = Sse::default();
        let frames = sse.feed(": keepalive\r\n\r\nevent: span.started\r\ndata: {\"span\":{\"name\":\"model.call\"}}\r\n\r\n");
        assert_eq!(frames.len(), 1, "the comment block is no frame");
        assert_eq!(human_line(&frames[0]), "span.started model.call");
    }

    #[test]
    fn a_line_names_the_event_the_trace_or_span_and_the_conversation() {
        let created = Frame {
            event: None,
            data: json!({
                "type": "trace.created",
                "trace_id": "t1",
                "trace": { "id": "t1", "name": "turn", "conversation": "a2a:room" },
            })
            .to_string(),
        };
        assert_eq!(
            human_line(&created),
            "trace.created turn conversation=a2a:room"
        );

        let delta = Frame {
            event: Some("model.delta".to_string()),
            data: json!({
                "type": "model.delta",
                "span_name": "model.call",
                "episode_name": "turn",
                "delta": { "kind": "text", "text": "hi" },
            })
            .to_string(),
        };
        assert_eq!(human_line(&delta), "model.delta model.call text");

        // No parseable body still names its event.
        let bare = Frame {
            event: Some("trace.failed".to_string()),
            data: "not json".to_string(),
        };
        assert_eq!(human_line(&bare), "trace.failed");
    }
}
