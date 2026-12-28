//! `tsk trace` as a terminal UI: the `/trace` stream, folded by
//! [`crate::trace_state`] into episodes, drawn as one continuous
//! transcript — Pi's session view, not a span tree: user messages,
//! assistant prose with tool cards inline (deltas streaming into the
//! open block), plumbing spans as one dim line each, newest at the
//! bottom — under a header and a keybinding footer. No panes, no
//! selection, no indentation: the scroll is the interface, which is
//! what makes replaying a long history readable.
//!
//! The loop never blocks on either side: the network stream, terminal
//! events, and a redraw tick are `tokio::select!`-ed together, so input
//! stays live while a quiet stream replays. Space pauses applying events
//! (they buffer, counted in the header) until pressed again. The terminal
//! is restored by a drop guard, so an error return or a panic unwinds
//! through the same cleanup as a clean quit.
//!
//! Keys: `q` or Ctrl-C quit; `↑`/`↓` (or `k`/`j`) scroll by line,
//! `PgUp`/`PgDn` by page, `Home`/`g` to the top, `End`/`G` back to the
//! latest (the default: the view sticks to the newest line until you
//! scroll away, and new arrivals don't move a scrolled-up viewport);
//! the mouse wheel scrolls too. Space pauses the stream.

use std::collections::VecDeque;
use std::io;
use std::time::Duration;

use crossterm::event::{
    DisableMouseCapture, EnableMouseCapture, Event, EventStream, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers, MouseEventKind,
};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use futures_util::StreamExt;
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::Paragraph;
use serde_json::Value;
use stable_eyre::eyre::{Context, Result, eyre};

use crate::client::Client;
use crate::trace::{Frame, Sse};
use crate::trace_state::{BlockKind, Episode, Span, TraceStore, format_duration, transcript_spans};

/// How often the screen redraws its running durations with no input and
/// no frames: a quarter second keeps the header honest without spinning.
const TICK: Duration = Duration::from_millis(250);

/// How far a page key scrolls the transcript, in lines.
const PAGE: usize = 20;

/// How far one mouse-wheel notch scrolls, in lines.
const WHEEL: usize = 3;

/// How long to wait before retrying a dropped trace stream.
const RECONNECT: Duration = Duration::from_secs(2);

/// The stream's state, as the header prints it.
#[derive(Debug, Clone)]
enum ConnState {
    Connecting,
    Reconnecting,
    Live,
    Failed(String),
}

impl ConnState {
    fn label(&self) -> String {
        match self {
            ConnState::Connecting => "connecting".to_string(),
            ConnState::Reconnecting => "reconnecting".to_string(),
            ConnState::Live => "live".to_string(),
            ConnState::Failed(error) => format!("failed: {error}"),
        }
    }
}

/// Everything the screen shows: the store and the scroll position.
/// `scroll_up` counts lines away from the latest line (0 = following
/// the tail), so new arrivals never move a scrolled-up viewport and
/// the view sticks to the newest line by default. Rendering only reads
/// a `View`; the loop and the key handler are the only writers.
#[derive(Debug)]
struct View {
    url: String,
    state: ConnState,
    store: TraceStore,
    scroll_up: usize,
    paused: bool,
    pending: VecDeque<(String, Value)>,
    quit: bool,
}

impl View {
    fn new(url: String) -> Self {
        Self {
            url,
            state: ConnState::Connecting,
            store: TraceStore::default(),
            scroll_up: 0,
            paused: false,
            pending: VecDeque::new(),
            quit: false,
        }
    }

    /// Fold one event in — or buffer it while paused.
    fn apply_event(&mut self, kind: &str, body: &Value) {
        if self.paused {
            self.pending.push_back((kind.to_string(), body.clone()));
            return;
        }
        self.store.apply(kind, body);
    }

    fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
        if !paused {
            let buffered: Vec<(String, Value)> = self.pending.drain(..).collect();
            for (kind, body) in buffered {
                self.store.apply(&kind, &body);
            }
        }
    }

    /// Scroll the transcript: positive steps move up (away from the
    /// latest line), negative steps move back down toward it.
    /// `scroll_up == 0` is following the tail.
    fn scroll_by(&mut self, step: isize) {
        if step > 0 {
            self.scroll_up = self.scroll_up.saturating_add(step as usize);
        } else {
            self.scroll_up = self.scroll_up.saturating_sub((-step) as usize);
        }
    }

    /// One key press: scroll keys steer the transcript, space pauses
    /// applying events, `q`/Ctrl-C quit.
    fn on_key(&mut self, key: KeyEvent) {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            self.quit = true;
            return;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('Q') => self.quit = true,
            KeyCode::Char(' ') => self.set_paused(!self.paused),
            KeyCode::Up | KeyCode::Char('k') => self.scroll_by(1),
            KeyCode::Down | KeyCode::Char('j') => self.scroll_by(-1),
            KeyCode::PageUp => self.scroll_by(PAGE as isize),
            KeyCode::PageDown => self.scroll_by(-(PAGE as isize)),
            KeyCode::Home | KeyCode::Char('g') => self.scroll_up = usize::MAX,
            KeyCode::End | KeyCode::Char('G') => self.scroll_up = 0,
            _ => {}
        }
    }

    fn on_mouse(&mut self, kind: MouseEventKind) {
        match kind {
            MouseEventKind::ScrollUp => self.scroll_by(WHEEL as isize),
            MouseEventKind::ScrollDown => self.scroll_by(-(WHEEL as isize)),
            _ => {}
        }
    }
}

/// Follow `/trace` in the TUI until `q`, Ctrl-C, or the process is killed.
/// The connect happens before the alternate screen is entered, so a refused
/// caller is an ordinary error line, not a screen full of escape codes.
pub async fn run(client: &Client, after: Option<&str>, limit: usize) -> Result<()> {
    let _guard = Restore::enter().context("entering the terminal")?;
    let mut terminal =
        Terminal::new(CrosstermBackend::new(io::stdout())).context("creating the terminal")?;
    let mut view = View::new(client.base().to_string());
    let mut keys = EventStream::new();
    let mut keys_done = false;
    let mut tick = tokio::time::interval(TICK);
    let mut after = after.map(str::to_string);
    let mut last_after = after.clone();
    'outer: while !view.quit {
        // Connect (retrying on failure).
        view.state = if after.is_some() && last_after.is_some() {
            ConnState::Reconnecting
        } else {
            ConnState::Connecting
        };
        let mut response = loop {
            match client.trace_response(after.as_deref(), Some(limit)).await {
                Ok(r) => break r,
                Err(error) => {
                    view.state = ConnState::Failed(error);
                    // Wait, but keep the UI live and allow quit.
                    let deadline = tokio::time::Instant::now() + RECONNECT;
                    while tokio::time::Instant::now() < deadline && !view.quit {
                        terminal
                            .draw(|frame| draw(frame, &view))
                            .context("drawing the terminal")?;
                        tokio::select! {
                            _ = tokio::signal::ctrl_c() => { view.quit = true; }
                            key = keys.next(), if !keys_done => {
                                match key {
                                    Some(Ok(Event::Key(k))) if k.kind != KeyEventKind::Release => view.on_key(k),
                                    Some(Ok(Event::Mouse(m))) => view.on_mouse(m.kind),
                                    Some(Ok(_)) => {}
                                    Some(Err(_)) | None => keys_done = true,
                                }
                            }
                            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                        }
                    }
                    if view.quit {
                        break 'outer;
                    }
                }
            }
        };
        if view.quit {
            break;
        }
        view.state = ConnState::Live;
        let mut sse = Sse::default();
        let mut stream_done = false;
        while !stream_done && !view.quit {
            terminal
                .draw(|frame| draw(frame, &view))
                .context("drawing the terminal")?;
            tokio::select! {
                _ = tokio::signal::ctrl_c() => { view.quit = true; }
                key = keys.next(), if !keys_done => {
                    match key {
                        Some(Ok(Event::Key(key))) if key.kind != KeyEventKind::Release => {
                            view.on_key(key);
                        }
                        Some(Ok(Event::Mouse(mouse))) => view.on_mouse(mouse.kind),
                        Some(Ok(_)) => {}
                        _ => keys_done = true,
                    }
                }
                _ = tick.tick() => {}
                chunk = response.chunk(), if !stream_done => {
                    match chunk {
                        Ok(Some(bytes)) => {
                            let text = String::from_utf8_lossy(&bytes);
                            for frame in sse.feed(&text) {
                                if let Some(ts) = trace_started_at(&frame) {
                                    last_after = Some(ts);
                                }
                                apply_frame(&mut view, &frame);
                            }
                        }
                        Ok(None) => {
                            for frame in sse.finish() {
                                if let Some(ts) = trace_started_at(&frame) {
                                    last_after = Some(ts);
                                }
                                apply_frame(&mut view, &frame);
                            }
                            stream_done = true;
                        }
                        Err(error) => {
                            view.state = ConnState::Failed(error.to_string());
                            stream_done = true;
                        }
                    }
                }
            }
        }
        if view.quit {
            break;
        }
        // Prepare to reconnect from the last seen episode.
        if let Some(ts) = &last_after {
            after = Some(ts.clone());
        }
        view.state = ConnState::Reconnecting;
        // brief pause, UI live
        let deadline = tokio::time::Instant::now() + RECONNECT;
        while tokio::time::Instant::now() < deadline && !view.quit {
            terminal
                .draw(|frame| draw(frame, &view))
                .context("drawing the terminal")?;
            tokio::select! {
                _ = tokio::signal::ctrl_c() => { view.quit = true; }
                key = keys.next(), if !keys_done => {
                    match key {
                        Some(Ok(Event::Key(k))) if k.kind != KeyEventKind::Release => view.on_key(k),
                        Some(Ok(Event::Mouse(m))) => view.on_mouse(m.kind),
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => keys_done = true,
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }
    Ok(())
}

fn trace_started_at(frame: &Frame) -> Option<String> {
    let body: Value = serde_json::from_str(&frame.data).ok()?;
    let trace = body.get("trace")?;
    trace.get("started_at").and_then(Value::as_str).map(str::to_string)
        .or_else(|| body.get("trace")?.get("startedAt").and_then(Value::as_str).map(str::to_string))
}

/// One SSE frame as a store event: the frame's event name, else the body's
/// `type`, and the body when it parses (an unparseable body folds to null,
/// which the store ignores — the line mode shows it, the TUI skips it).
fn apply_frame(view: &mut View, frame: &Frame) {
    let body: Value = serde_json::from_str(&frame.data).unwrap_or(Value::Null);
    let kind = frame
        .event
        .clone()
        .filter(|kind| !kind.is_empty())
        .or_else(|| body.get("type").and_then(Value::as_str).map(str::to_string));
    if let Some(kind) = kind {
        view.apply_event(&kind, &body);
    }
}

/// Restores the terminal on drop: raw mode off, alternate screen left,
/// cursor shown. Declared before the terminal, so it drops after it — and
/// a panic unwinds through it exactly like a clean quit does.
struct Restore(bool);

impl Restore {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        match execute!(
            io::stdout(),
            EnterAlternateScreen,
            EnableMouseCapture,
            crossterm::cursor::Hide
        ) {
            Ok(()) => Ok(Self(true)),
            Err(error) => {
                let _ = disable_raw_mode();
                Err(error)
            }
        }
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        let _ = disable_raw_mode();
        let _ = execute!(
            io::stdout(),
            DisableMouseCapture,
            LeaveAlternateScreen,
            crossterm::cursor::Show
        );
    }
}

/// Draw the whole screen from the view. Pure read: the same view always
/// draws the same screen. The transcript is sliced to the visible
/// window here (not `Paragraph::scroll`, whose u16 offset would wrap on
/// a long history): the offset counts back from the latest line by
/// `scroll_up`.
fn draw(frame: &mut ratatui::Frame<'_>, view: &View) {
    let rows = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .split(frame.area());

    let paused_note = if view.paused {
        format!(" · PAUSED ({} buffered)", view.pending.len())
    } else {
        String::new()
    };
    let header = format!(
        "tsk trace · {} · {} · {} traces · {} spans{}",
        view.url,
        view.state.label(),
        view.store.episodes().len(),
        view.store.span_count(),
        paused_note,
    );
    frame.render_widget(Paragraph::new(header), rows[0]);

    let lines = transcript_lines(view);
    let height = rows[1].height as usize;
    let offset = lines
        .len()
        .saturating_sub(height.saturating_add(view.scroll_up));
    let end = (offset + height).min(lines.len());
    frame.render_widget(Paragraph::new(lines[offset..end].to_vec()), rows[1]);

    let position = if view.scroll_up == 0 {
        "following latest"
    } else if view.paused {
        "paused"
    } else {
        "scrolled up — End for latest"
    };
    let footer = format!(
        "↑↓/jk scroll · PgUp/PgDn page · Home/End jump · wheel scroll · space pause · q/Ctrl-C quit — {position}"
    );
    frame.render_widget(Paragraph::new(footer), rows[2]);
}

/// The whole stream as transcript lines: each episode under its header,
/// its spans flat in start order as chat blocks — `arrival` as the user
/// message, `model.call` as the assistant's prose (deltas streaming in
/// while it runs), `tool.call` as a card — and the plumbing spans
/// (intake, judge, turn, wake) as one dim line each, a separator rather
/// than a block. Nothing indents: Pi's session view is the shape, a
/// sequence a person reads top to bottom, not a span waterfall.
fn transcript_lines(view: &View) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for episode in view.store.episodes() {
        let duration = episode
            .duration_ms()
            .map(format_duration)
            .unwrap_or_default();
        // A running episode's wire status is `unset` (or empty on a
        // span-first stub); the header says running, styled as such
        // below, instead of leaking the store's unset marker.
        let status = if !episode.ended() && (episode.status.is_empty() || episode.status == "unset")
        {
            "running"
        } else {
            episode.status.as_str()
        };
        let mut head = format!(
            "{} {} {} · {} · {}",
            episode_marker(episode),
            short_time(&episode.started_at),
            episode.name,
            episode.conversation.as_deref().unwrap_or("-"),
            status,
        );
        if !duration.is_empty() {
            head.push(' ');
            head.push_str(&duration);
        }
        let mut line = Line::from(head);
        if episode.status.contains("error") || episode.status.contains("fail") {
            line = line.style(Style::default().fg(Color::Red).add_modifier(Modifier::BOLD));
        } else if !episode.ended() {
            line = line.style(
                Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
            );
        } else {
            line = line.style(Style::default().add_modifier(Modifier::BOLD));
        }
        lines.push(line);
        let mut first_block = true;
        for span in transcript_spans(episode) {
            let is_error = span.status.contains("error")
                || span.status.contains("fail")
                || span.error.is_some();
            // A chat block starts after a breath of space; system lines
            // sit tight like the seams they are. The first block under a
            // header needs none — the header is already its separation.
            let grouped = matches!(
                span.block_kind(),
                BlockKind::User | BlockKind::Assistant | BlockKind::Tool
            );
            if grouped && !first_block {
                lines.push(Line::from(""));
            }
            if grouped {
                first_block = false;
            }
            match span.block_kind() {
                BlockKind::User => {
                    if let Some(text) = span.block_text() {
                        for text_line in text.lines() {
                            lines.push(
                                Line::from(text_line.to_string()).style(
                                    Style::default()
                                        .fg(Color::DarkGray)
                                        .add_modifier(Modifier::BOLD),
                                ),
                            );
                        }
                    }
                }
                BlockKind::Assistant => {
                    if span.has_reasoning() {
                        lines.push(
                            Line::from("Thinking...")
                                .style(Style::default().add_modifier(Modifier::DIM)),
                        );
                    }
                    if let Some(text) = span.block_text() {
                        for text_line in text.lines() {
                            lines.push(Line::from(text_line.to_string()));
                        }
                    }
                }
                BlockKind::Tool => {
                    let name = tool_name(span);
                    let mut header = format!("tool {name}");
                    if !span.finished {
                        header.push_str(" running");
                    }
                    let header_style = if is_error {
                        Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
                    } else {
                        Style::default().add_modifier(Modifier::BOLD)
                    };
                    lines.push(Line::from(header).style(header_style));
                    let body_style = if is_error {
                        Style::default().fg(Color::Red)
                    } else {
                        Style::default().add_modifier(Modifier::DIM)
                    };
                    let summary = span.summary_lines();
                    for dl in summary.iter().take(10) {
                        lines.push(Line::from(dl.clone()).style(body_style));
                    }
                    if summary.len() > 10 {
                        lines.push(
                            Line::from(format!("... (+{} lines)", summary.len() - 10))
                                .style(body_style),
                        );
                    }
                    if is_error && let Some(error) = &span.error {
                        lines.push(Line::from(error.clone()).style(body_style));
                    }
                }
                BlockKind::System => {
                    let name = if span.name.is_empty() {
                        span.span_id.as_str()
                    } else {
                        span.name.as_str()
                    };
                    let mut text = name.to_string();
                    if span.finished {
                        if let Some(duration) = span
                            .duration_ms()
                            .map(format_duration)
                            .filter(|d| !d.is_empty())
                        {
                            text.push_str(" · ");
                            text.push_str(&duration);
                        }
                        if let Some(note) = system_note(span) {
                            text.push_str(" · ");
                            text.push_str(&note);
                        }
                    } else {
                        text.push_str(" running");
                    }
                    let style = if is_error {
                        Style::default().fg(Color::Red)
                    } else {
                        Style::default().add_modifier(Modifier::DIM)
                    };
                    lines.push(Line::from(text).style(style));
                }
            }
        }
    }
    if lines.is_empty() {
        lines.push(Line::from("(waiting for episodes…)"));
    }
    lines
}

/// A tool card's header name: the tool the span ran, falling back to the
/// span name when the finished attributes have not landed yet.
fn tool_name(span: &Span) -> &str {
    span.attributes
        .get("tool.name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .unwrap_or(span.name.as_str())
}

/// The one thing a plumbing span is worth saying out loud: a judge's
/// decision, a turn's outcome, a wake's verdict. Durations and the rest
/// of the attributes stay in `--raw`; the transcript is not a dump.
fn system_note(span: &Span) -> Option<String> {
    let attrs = span.attributes.as_object()?;
    for key in ["judge.decision", "turn.outcome", "wake.declined"] {
        match attrs.get(key) {
            Some(Value::String(text)) => return Some(text.clone()),
            Some(Value::Bool(true)) => return Some("declined".to_string()),
            Some(Value::Bool(false)) => return Some("accepted".to_string()),
            _ => {}
        }
    }
    None
}

fn episode_marker(episode: &Episode) -> &'static str {
    if !episode.ended() {
        "[run]"
    } else if episode.status.contains("error") || episode.status.contains("fail") {
        "[err]"
    } else {
        "[ok]"
    }
}

/// The clock part of an RFC3339 instant, for episode headers.
fn short_time(started_at: &str) -> &str {
    match started_at.get(11..19) {
        Some(time) if started_at.len() >= 19 => time,
        _ => started_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyEvent};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn seeded() -> View {
        let mut view = View::new("http://127.0.0.1:7420".to_string());
        view.apply_event(
            "trace.created",
            &json!({"trace":{"id":"t1","name":"turn","conversation":"a2a:room","started_at":"2026-01-01T00:00:00Z"}}),
        );
        view.apply_event(
            "span.started",
            &json!({"trace_id":"t1","span_id":"s0","span":{"id":"s0","name":"turn","started_at":"2026-01-01T00:00:00Z"}}),
        );
        view.apply_event(
            "span.started",
            &json!({"trace_id":"t1","span_id":"s1","span":{"id":"s1","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z"}}),
        );
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"t1","span_id":"s1","span":{"id":"s1","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","status":"ok","attributes":{"model.reply":"Hello"}}}),
        );
        view
    }

    #[test]
    fn the_screen_reads_as_a_transcript_not_a_tree() {
        // The screenshot regression: spans indented by depth with raw
        // attribute lines under each. The transcript shows the user's
        // words, the assistant's prose, and one dim line per plumbing
        // span — flat.
        let mut view = View::new("http://127.0.0.1:7420".to_string());
        view.apply_event(
            "trace.created",
            &json!({"trace":{"id":"t5","name":"turn","conversation":"discord:#1","started_at":"2026-01-01T00:00:00Z"}}),
        );
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"t5","span_id":"s1","span":{"id":"s1","name":"arrival","started_at":"2026-01-01T00:00:00.010Z","ended_at":"2026-01-01T00:00:00.020Z","status":"ok","attributes":{"arrival.text":"why did the token die"}}}),
        );
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"t5","span_id":"s2","span":{"id":"s2","name":"model.call","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","status":"ok","attributes":{"model.reply":"It died because JWT","model.tokens.in":174875,"model.tokens.out":6}}}),
        );
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"t5","span_id":"s3","span":{"id":"s3","name":"tool.call","started_at":"2026-01-01T00:00:00.200Z","ended_at":"2026-01-01T00:00:00.300Z","status":"ok","attributes":{"tool.name":"bash","tool.args":"{\"command\":\"journalctl -u kaguya\"}","tool.result":"{\"output\":\"one line\",\"exitCode\":0}","tool.bytes":8}}}),
        );
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"t5","span_id":"s4","span":{"id":"s4","name":"judge","started_at":"2026-01-01T00:00:00.400Z","ended_at":"2026-01-01T00:00:00.410Z","status":"ok","attributes":{"judge.decision":"woke","judge.respond_milli":750}}}),
        );
        let backend = TestBackend::new(100, 40);
        let mut terminal = Terminal::new(backend).expect("a test terminal");
        terminal.draw(|frame| draw(frame, &view)).expect("a draw");
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("why did the token die"), "{text}");
        assert!(text.contains("It died because JWT"), "{text}");
        assert!(text.contains("tool bash"), "{text}");
        assert!(text.contains("journalctl -u kaguya"), "{text}");
        assert!(text.contains("judge"), "{text}");
        assert!(text.contains("woke"), "{text}");
        assert!(
            !text.contains("judge.respond_milli"),
            "plumbing attributes stay out of the transcript: {text}"
        );
        assert!(
            !text.contains("model.call"),
            "span names are not transcript lines: {text}"
        );
        for line in text.lines() {
            assert!(
                !line.starts_with(" "),
                "nothing indents in a transcript: {line:?}"
            );
        }
    }

    #[test]
    fn the_screen_names_the_episode_and_its_spans() {
        let view = seeded();
        let backend = TestBackend::new(100, 30);
        let mut terminal = Terminal::new(backend).expect("a test terminal");
        terminal.draw(|frame| draw(frame, &view)).expect("a draw");
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("turn"), "{text}");
        assert!(text.contains("a2a:room"), "{text}");
        assert!(text.contains("Hello"), "the finished span's detail: {text}");
    }

    #[test]
    fn a_running_episode_renders_its_started_spans_not_a_bare_run_header() {
        // The live-streaming bug as the user saw it: a running turn
        // showed only a floating `[run] … unset` header, because the
        // opening frame keyed its episode by the `trace:<ulid>` row id
        // while its spans and deltas keyed theirs by the 32-hex tracer
        // id. Now the running episode is in the transcript from its
        // opening frame — spans as they start, deltas streaming into
        // the open assistant block — and its finish settles it in place.
        let mut view = View::new("http://127.0.0.1:7420".to_string());
        view.apply_event(
            "episode_started",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","trace":{"id":"trace:1669zu15tm1aztaezmy4","name":"turn","conversation":"a2a:room","status":"unset","started_at":"2026-01-01T00:00:00Z","ended_at":null}}),
        );
        view.apply_event(
            "span.started",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d75085629","span":{"id":"18f1304d75085629","name":"turn","parent_id":null,"status":"unset","started_at":"2026-01-01T00:00:00Z","ended_at":null}}),
        );
        view.apply_event(
            "span.started",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d7508562a","span":{"id":"18f1304d7508562a","name":"model.call","parent_id":"18f1304d75085629","status":"unset","started_at":"2026-01-01T00:00:00.100Z","ended_at":null}}),
        );
        view.apply_event(
            "model.delta",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d7508562a","span_name":"model.call","episode_name":"turn","delta":{"kind":"reasoning","text":"checking the log"}}),
        );
        view.apply_event(
            "model.delta",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d7508562a","span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"streaming "}}),
        );
        view.apply_event(
            "model.delta",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d7508562a","span_name":"model.call","episode_name":"turn","delta":{"kind":"text","text":"answer"}}),
        );
        assert_eq!(view.store.episodes().len(), 1, "one running episode");
        assert_eq!(view.store.episodes()[0].spans.len(), 2, "its started spans");
        let backend = TestBackend::new(100, 30);
        let mut terminal = Terminal::new(backend).expect("a test terminal");
        terminal.draw(|frame| draw(frame, &view)).expect("a draw");
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("[run]"), "styled running: {text}");
        assert!(text.contains("running"), "the header says running: {text}");
        assert!(!text.contains("unset"), "no leaked unset status: {text}");
        assert!(text.contains("turn"), "{text}");
        assert!(text.contains("Thinking..."), "streamed reasoning: {text}");
        assert!(
            text.contains("streaming answer"),
            "deltas stream into the open block before any finish: {text}"
        );

        // Finishing settles the same episode in place, still following
        // the tail (scroll-up untouched).
        view.apply_event(
            "span.finished",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","span_id":"18f1304d7508562a","span":{"id":"18f1304d7508562a","name":"model.call","parent_id":"18f1304d75085629","status":"ok","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","attributes":{"model.reply":"streaming answer"}}}),
        );
        view.apply_event(
            "episode_finished",
            &json!({"trace_id":"18f1304d7508562718f1304d75085628","trace":{"id":"trace:1669zu15tm1aztaezmy4","name":"turn","conversation":"a2a:room","status":"ok","started_at":"2026-01-01T00:00:00Z","ended_at":"2026-01-01T00:00:00.700Z"}}),
        );
        assert_eq!(view.store.episodes().len(), 1, "settled, not duplicated");
        assert_eq!(view.scroll_up, 0, "still following the tail");
        terminal.draw(|frame| draw(frame, &view)).expect("a draw");
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("[ok]"), "settled in place: {text}");
        assert!(text.contains("streaming answer"), "{text}");
    }

    #[test]
    fn keys_scroll_the_transcript() {
        let mut view = seeded();
        assert_eq!(view.scroll_up, 0, "following the latest line");
        view.on_key(key(KeyCode::Up));
        view.on_key(key(KeyCode::Char('k')));
        assert_eq!(view.scroll_up, 2);
        // New arrivals do not move a scrolled-up viewport.
        view.apply_event(
            "trace.created",
            &json!({"trace":{"id":"t2","name":"wake","started_at":"2026-01-01T00:01:00Z"}}),
        );
        assert_eq!(view.scroll_up, 2);
        view.on_key(key(KeyCode::Down));
        assert_eq!(view.scroll_up, 1);
        view.on_key(key(KeyCode::PageDown));
        assert_eq!(
            view.scroll_up, 0,
            "paging down saturates at the latest line"
        );
        view.on_key(key(KeyCode::Home));
        assert_eq!(view.scroll_up, usize::MAX);
        view.on_key(key(KeyCode::End));
        assert_eq!(view.scroll_up, 0);
        // q quits.
        view.on_key(key(KeyCode::Char('q')));
        assert!(view.quit);
    }

    #[test]
    fn pausing_buffers_events_until_resumed() {
        let mut view = seeded();
        view.set_paused(true);
        view.apply_event(
            "trace.created",
            &json!({"trace":{"id":"t2","name":"wake","started_at":"2026-01-01T00:01:00Z"}}),
        );
        assert_eq!(view.store.episodes().len(), 1, "buffered, not applied");
        assert_eq!(view.pending.len(), 1);
        view.set_paused(false);
        assert_eq!(
            view.store.episodes().len(),
            2,
            "resuming applies the buffer"
        );
        assert!(view.pending.is_empty());
    }
}
