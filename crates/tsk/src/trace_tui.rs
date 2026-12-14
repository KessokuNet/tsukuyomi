//! `tsk trace` as a terminal UI: the `/trace` stream, folded by
//! [`crate::trace_state`] into episodes and span trees, drawn as one
//! continuous waterfall — every episode's spans stream past in a single
//! scroll, newest at the bottom — under a header and a keybinding
//! footer. No panes, no selection: the scroll is the interface, which
//! is what makes replaying a long history readable.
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

use std::collections::{HashSet, VecDeque};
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
use crate::trace_state::{Episode, Span, TraceStore, format_duration, span_rows};

/// How often the screen redraws its running durations with no input and
/// no frames: a quarter second keeps the header honest without spinning.
const TICK: Duration = Duration::from_millis(250);

/// How far a page key scrolls the waterfall, in lines.
const PAGE: usize = 20;

/// How far one mouse-wheel notch scrolls, in lines.
const WHEEL: usize = 3;

/// The stream's state, as the header prints it.
#[derive(Debug, Clone)]
enum ConnState {
    Connecting,
    Live,
    Closed,
    Failed(String),
}

impl ConnState {
    fn label(&self) -> String {
        match self {
            ConnState::Connecting => "connecting".to_string(),
            ConnState::Live => "live".to_string(),
            ConnState::Closed => "stream ended".to_string(),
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

    /// Scroll the waterfall: positive steps move up (away from the
    /// latest line), negative steps move back down toward it.
    /// `scroll_up == 0` is following the tail.
    fn scroll_by(&mut self, step: isize) {
        if step > 0 {
            self.scroll_up = self.scroll_up.saturating_add(step as usize);
        } else {
            self.scroll_up = self.scroll_up.saturating_sub((-step) as usize);
        }
    }

    /// One key press: scroll keys steer the waterfall, space pauses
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
    let mut response = client
        .trace_response(after, Some(limit))
        .await
        .map_err(|error| eyre!(error))?;
    let _guard = Restore::enter().context("entering the terminal")?;
    let mut terminal =
        Terminal::new(CrosstermBackend::new(io::stdout())).context("creating the terminal")?;
    let mut view = View::new(client.base().to_string());
    view.state = ConnState::Live;
    let mut keys = EventStream::new();
    let mut sse = Sse::default();
    let mut stream_done = false;
    let mut keys_done = false;
    let mut tick = tokio::time::interval(TICK);
    loop {
        terminal
            .draw(|frame| draw(frame, &view))
            .context("drawing the terminal")?;
        if view.quit {
            break;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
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
                            apply_frame(&mut view, &frame);
                        }
                    }
                    Ok(None) => {
                        for frame in sse.finish() {
                            apply_frame(&mut view, &frame);
                        }
                        view.state = ConnState::Closed;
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
    Ok(())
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
/// draws the same screen. The waterfall is sliced to the visible window
/// here (not `Paragraph::scroll`, whose u16 offset would wrap on a long
/// history): the offset counts back from the latest line by `scroll_up`.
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

    let lines = waterfall_lines(view);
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

/// The whole stream as waterfall lines: each episode as a header, its
/// spans indented by depth in start order, and a span's detail (stored
/// attributes, or its live streamed text while it runs) inline beneath
/// it, capped so one verbose span cannot flood the scroll.
fn waterfall_lines(view: &View) -> Vec<Line<'static>> {
    let collapsed = HashSet::new();
    let mut lines = Vec::new();
    for episode in view.store.episodes() {
        let duration = episode
            .duration_ms()
            .map(format_duration)
            .unwrap_or_default();
        let mut head = format!(
            "{} {} {} · {} · {}",
            episode_marker(episode),
            short_time(&episode.started_at),
            episode.name,
            episode.conversation.as_deref().unwrap_or("-"),
            episode.status,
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
        for row in span_rows(episode, &collapsed) {
            let Some(span) = episode.span(&row.span_id) else {
                continue;
            };
            let indent = "  ".repeat(row.depth);
            let name = if span.name.is_empty() {
                span.span_id.as_str()
            } else {
                span.name.as_str()
            };
            let running = if span.finished {
                span.duration_ms().map(format_duration).unwrap_or_default()
            } else {
                "running".to_string()
            };
            let mut text = format!("{indent}{name}");
            if !running.is_empty() {
                text.push(' ');
                text.push_str(&running);
            }
            if !span.status.is_empty() {
                text.push(' ');
                text.push_str(&span.status);
            }
            let mut line = Line::from(text);
            if span.status.contains("error") || span.status.contains("fail") || span.error.is_some()
            {
                line = line.style(Style::default().fg(Color::Red));
            } else if !span.finished {
                line = line.style(Style::default().fg(Color::Yellow));
            }
            lines.push(line);
            let detail = span.detail_text();
            if detail.starts_with('(') {
                continue; // "(no attributes)" / "(running — …)": no inline detail to show
            }
            let detail_lines: Vec<&str> = detail.lines().collect();
            for dl in detail_lines.iter().take(10) {
                lines.push(
                    Line::from(format!("{indent}  {dl}"))
                        .style(Style::default().add_modifier(Modifier::DIM)),
                );
            }
            if detail_lines.len() > 10 {
                lines.push(
                    Line::from(format!(
                        "{indent}  ⋮ {} more lines",
                        detail_lines.len() - 10
                    ))
                    .style(Style::default().add_modifier(Modifier::DIM)),
                );
            }
        }
    }
    if lines.is_empty() {
        lines.push(Line::from("(waiting for episodes…)"));
    }
    lines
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
            &json!({"trace_id":"t1","span_id":"s1","span":{"id":"s1","name":"model.call","parent_id":"s0","started_at":"2026-01-01T00:00:00.100Z","ended_at":"2026-01-01T00:00:00.600Z","status":"ok","attributes":{"reply":"Hello"}}}),
        );
        view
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
        assert!(text.contains("model.call"), "{text}");
        assert!(text.contains("a2a:room"), "{text}");
        assert!(text.contains("Hello"), "the finished span's detail: {text}");
    }

    #[test]
    fn keys_scroll_the_waterfall() {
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
