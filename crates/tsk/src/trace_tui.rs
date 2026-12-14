//! `tsk trace` as a terminal UI: the `/trace` stream, folded by
//! [`crate::trace_state`] into episodes and span trees, drawn in three
//! panes — episodes, the selected episode's spans, and the selected
//! span's detail — under a header and a keybinding footer.
//!
//! The loop never blocks on either side: the network stream, terminal
//! events, and a redraw tick are `tokio::select!`-ed together, so input
//! stays live while a quiet stream replays. Space pauses applying events
//! (they buffer, counted in the header) until pressed again. The terminal
//! is restored by a drop guard, so an error return or a panic unwinds
//! through the same cleanup as a clean quit.
//!
//! Keys: `q` or Ctrl-C quit; `Tab` cycles pane focus; in the episode pane
//! `↑`/`↓` (or `k`/`j`) pick an episode and `Enter`/`→` focuses its spans;
//! in the span pane `↑`/`↓` move, `Enter` expands or collapses a span,
//! `→` expands, `←` collapses or jumps to the parent; in the detail pane
//! `j`/`k` and `PgUp`/`PgDn` scroll. `PgUp`/`PgDn` page the list panes.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::time::Duration;

use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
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
use ratatui::widgets::{Block, Borders, Paragraph};
use serde_json::Value;
use stable_eyre::eyre::{Context, Result, eyre};

use crate::client::Client;
use crate::trace::{Frame, Sse};
use crate::trace_state::{Episode, Span, TraceStore, format_duration, span_rows};

/// How often the screen redraws its running durations with no input and
/// no frames: a quarter second keeps the header honest without spinning.
const TICK: Duration = Duration::from_millis(250);

/// How far a page key moves a selection, or scrolls the detail.
const PAGE: usize = 10;

/// Which pane the keys steer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Focus {
    Episodes,
    Spans,
    Detail,
}

impl Focus {
    fn cycle(self, forward: bool) -> Self {
        let panes = [Focus::Episodes, Focus::Spans, Focus::Detail];
        let at = panes.iter().position(|pane| *pane == self).unwrap_or(0);
        let next = if forward {
            (at + 1) % panes.len()
        } else {
            (at + panes.len() - 1) % panes.len()
        };
        panes[next]
    }

    fn label(self) -> &'static str {
        match self {
            Focus::Episodes => "episodes",
            Focus::Spans => "spans",
            Focus::Detail => "detail",
        }
    }
}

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

/// Everything the screen shows, and where the keys point: the store, the
/// selections, the expansion state, and the scroll. Rendering only reads a
/// `View`; the loop and the key handler are the only writers.
#[derive(Debug)]
struct View {
    url: String,
    state: ConnState,
    focus: Focus,
    store: TraceStore,
    episode_at: usize,
    span_id: Option<String>,
    collapsed: HashSet<String>,
    detail_scroll: u16,
    paused: bool,
    pending: VecDeque<(String, Value)>,
    quit: bool,
}

impl View {
    fn new(url: String) -> Self {
        Self {
            url,
            state: ConnState::Connecting,
            focus: Focus::Episodes,
            store: TraceStore::default(),
            episode_at: 0,
            span_id: None,
            collapsed: HashSet::new(),
            detail_scroll: 0,
            paused: false,
            pending: VecDeque::new(),
            quit: false,
        }
    }

    /// Fold one event in — or buffer it while paused. The selections are
    /// re-clamped afterwards, since a new episode or span can move the end
    /// of either list under the cursor.
    fn apply_event(&mut self, kind: &str, body: &Value) {
        if self.paused {
            self.pending.push_back((kind.to_string(), body.clone()));
            return;
        }
        self.store.apply(kind, body);
        self.clamp();
    }

    fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
        if !paused {
            let buffered: Vec<(String, Value)> = self.pending.drain(..).collect();
            for (kind, body) in buffered {
                self.store.apply(&kind, &body);
            }
            self.clamp();
        }
    }

    fn clamp(&mut self) {
        let count = self.store.episodes().len();
        if count == 0 {
            self.episode_at = 0;
            return;
        }
        if self.episode_at >= count {
            self.episode_at = count - 1;
        }
    }

    fn episode(&self) -> Option<&Episode> {
        self.store.episodes().get(self.episode_at)
    }

    fn rows(&self) -> Vec<crate::trace_state::SpanRow> {
        match self.episode() {
            Some(episode) => span_rows(episode, &self.collapsed),
            None => Vec::new(),
        }
    }

    /// The selected span row's index, resolving the remembered span id
    /// (falling back to the first row when it is not showing — collapsed
    /// under its parent, or not seen yet).
    fn span_at(&self, rows: &[crate::trace_state::SpanRow]) -> Option<usize> {
        if rows.is_empty() {
            return None;
        }
        match &self.span_id {
            Some(id) => Some(rows.iter().position(|row| &row.span_id == id).unwrap_or(0)),
            None => Some(0),
        }
    }

    fn span(&self) -> Option<&Span> {
        let episode = self.episode()?;
        let rows = self.rows();
        let at = self.span_at(&rows)?;
        episode.span(&rows[at].span_id)
    }

    fn move_episode(&mut self, step: isize) {
        let count = self.store.episodes().len();
        if count == 0 {
            return;
        }
        let next = (self.episode_at as isize + step).clamp(0, count as isize - 1);
        if next != self.episode_at as isize {
            self.episode_at = next as usize;
            self.span_id = None;
            self.detail_scroll = 0;
        }
    }

    fn move_span(&mut self, step: isize) {
        let rows = self.rows();
        let Some(at) = self.span_at(&rows) else {
            return;
        };
        let next = (at as isize + step).clamp(0, rows.len() as isize - 1) as usize;
        self.span_id = Some(rows[next].span_id.clone());
        self.detail_scroll = 0;
    }

    fn toggle_expand(&mut self) {
        let rows = self.rows();
        let Some(at) = self.span_at(&rows) else {
            return;
        };
        let row = &rows[at];
        if !row.has_children {
            return;
        }
        if self.collapsed.contains(&row.span_id) {
            self.collapsed.remove(&row.span_id);
        } else {
            self.collapsed.insert(row.span_id.clone());
        }
    }

    fn expand(&mut self) {
        let rows = self.rows();
        let Some(at) = self.span_at(&rows) else {
            return;
        };
        self.collapsed.remove(&rows[at].span_id);
    }

    /// `←` collapses the span, or — already collapsed, or a leaf — jumps
    /// to its parent instead.
    fn collapse_or_parent(&mut self) {
        let rows = self.rows();
        let Some(at) = self.span_at(&rows) else {
            return;
        };
        let row = rows[at].clone();
        if row.has_children && !row.collapsed {
            self.collapsed.insert(row.span_id);
            return;
        }
        let Some(span) = self.span() else { return };
        if let Some(parent_id) = span.parent_id.clone() {
            self.span_id = Some(parent_id);
            self.detail_scroll = 0;
        }
    }

    fn scroll_detail(&mut self, step: i32) {
        let next = self.detail_scroll as i32 + step;
        self.detail_scroll = next.clamp(0, i32::from(u16::MAX)) as u16;
    }

    /// One key press. `q` and Ctrl-C quit from any pane; everything else
    /// steers the focused one.
    fn on_key(&mut self, key: KeyEvent) {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            self.quit = true;
            return;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('Q') => self.quit = true,
            KeyCode::Tab => self.focus = self.focus.cycle(true),
            KeyCode::BackTab => self.focus = self.focus.cycle(false),
            KeyCode::Char(' ') => self.set_paused(!self.paused),
            KeyCode::Up | KeyCode::Char('k') => self.steer(-1),
            KeyCode::Down | KeyCode::Char('j') => self.steer(1),
            KeyCode::PageUp => self.steer(-(PAGE as isize)),
            KeyCode::PageDown => self.steer(PAGE as isize),
            KeyCode::Enter => match self.focus {
                Focus::Episodes => self.focus = Focus::Spans,
                Focus::Spans => self.toggle_expand(),
                Focus::Detail => {}
            },
            KeyCode::Right => match self.focus {
                Focus::Episodes => self.focus = Focus::Spans,
                Focus::Spans => self.expand(),
                Focus::Detail => {}
            },
            KeyCode::Left if self.focus == Focus::Spans => self.collapse_or_parent(),
            _ => {}
        }
    }

    /// A vertical step in the focused pane: a list move, or a detail scroll.
    fn steer(&mut self, step: isize) {
        match self.focus {
            Focus::Episodes => self.move_episode(step),
            Focus::Spans => self.move_span(step),
            Focus::Detail => self.scroll_detail(step as i32),
        }
    }
}

/// Follow `/trace` in the TUI until `q`, Ctrl-C, or the process is killed.
/// The connect happens before the alternate screen is entered, so a refused
/// caller is an ordinary error line, not a screen full of escape codes.
pub async fn run(client: &Client, after: Option<&str>) -> Result<()> {
    let mut response = client
        .trace_response(after)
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
        match execute!(io::stdout(), EnterAlternateScreen, crossterm::cursor::Hide) {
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
        let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
    }
}

/// Draw the whole screen from the view. Pure read: the same view always
/// draws the same screen.
fn draw(frame: &mut ratatui::Frame<'_>, view: &View) {
    let rows = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .split(frame.area());
    let panes = Layout::horizontal([
        Constraint::Percentage(26),
        Constraint::Percentage(34),
        Constraint::Percentage(40),
    ])
    .split(rows[1]);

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

    frame.render_widget(episode_lines(view), panes[0]);
    frame.render_widget(span_lines(view), panes[1]);
    frame.render_widget(detail_lines(view), panes[2]);

    let footer = format!(
        "focus: {} · q/Ctrl-C quit · Tab pane · ↑↓/jk move · Enter expand · space pause · PgUp/PgDn page — {}",
        view.focus.label(),
        if view.paused {
            "streaming paused"
        } else {
            "streaming"
        },
    );
    frame.render_widget(Paragraph::new(footer), rows[2]);
}

fn pane<'a>(title: &str, focused: bool, lines: Vec<Line<'a>>) -> Paragraph<'a> {
    let mut block = Block::default()
        .borders(Borders::ALL)
        .title(title.to_string());
    if focused {
        block = block.border_style(Style::default().fg(Color::Yellow));
    }
    Paragraph::new(lines).block(block)
}

fn episode_lines(view: &View) -> Paragraph<'_> {
    let mut lines = Vec::new();
    for (at, episode) in view.store.episodes().iter().enumerate() {
        let selected = at == view.episode_at && view.focus == Focus::Episodes;
        let prefix = if at == view.episode_at { "> " } else { "  " };
        let marker = episode_marker(episode);
        let duration = episode
            .duration_ms()
            .map(format_duration)
            .unwrap_or_default();
        let text = format!(
            "{prefix}{marker} {} {} {} {} {}",
            episode.name,
            episode.conversation.as_deref().unwrap_or("-"),
            episode.status,
            short_time(&episode.started_at),
            duration,
        );
        let mut line = Line::from(text);
        if selected {
            line = line.style(Style::default().add_modifier(Modifier::BOLD));
        }
        lines.push(line);
    }
    if lines.is_empty() {
        lines.push(Line::from("(waiting for episodes…)"));
    }
    pane("episodes", view.focus == Focus::Episodes, lines)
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

fn span_lines(view: &View) -> Paragraph<'_> {
    let rows = view.rows();
    let selected = view.span_at(&rows);
    let episode = view.episode();
    let mut lines = Vec::new();
    for (at, row) in rows.iter().enumerate() {
        let Some(span) = episode.and_then(|episode| episode.span(&row.span_id)) else {
            continue;
        };
        let marker = if !row.has_children {
            "  "
        } else if row.collapsed {
            "▸ "
        } else {
            "▾ "
        };
        let running = if span.finished {
            span.duration_ms().map(format_duration).unwrap_or_default()
        } else {
            "running".to_string()
        };
        let name = if span.name.is_empty() {
            span.span_id.as_str()
        } else {
            span.name.as_str()
        };
        let indent = "  ".repeat(row.depth);
        let prefix = if Some(at) == selected { "> " } else { "  " };
        let mut line = Line::from(format!(
            "{prefix}{indent}{marker}{name} {running} {}",
            span.status
        ));
        if Some(at) == selected && view.focus == Focus::Spans {
            line = line.style(Style::default().add_modifier(Modifier::BOLD));
        }
        lines.push(line);
    }
    if lines.is_empty() {
        lines.push(Line::from("(no spans yet)"));
    }
    pane("spans", view.focus == Focus::Spans, lines)
}

fn detail_lines(view: &View) -> Paragraph<'_> {
    let (title, text) = match view.span() {
        Some(span) => {
            let title = if span.name.is_empty() {
                "detail".to_string()
            } else {
                format!("detail: {}", span.name)
            };
            (title, span.detail_text())
        }
        None => ("detail".to_string(), "(select a span)".to_string()),
    };
    let lines: Vec<Line<'static>> = text
        .lines()
        .map(|line| Line::from(line.to_string()))
        .collect();
    pane(&title, view.focus == Focus::Detail, lines).scroll((view.detail_scroll, 0))
}

/// The clock part of an RFC3339 instant, for the episode list.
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
        let mut view = seeded();
        // Select the finished child span, whose attributes the detail shows.
        view.on_key(key(KeyCode::Tab));
        view.on_key(key(KeyCode::Char('j')));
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
    fn keys_move_select_and_expand() {
        let mut view = seeded();
        // Tab into spans, j down to the child span.
        view.on_key(key(KeyCode::Tab));
        assert_eq!(view.focus, Focus::Spans);
        view.on_key(key(KeyCode::Char('j')));
        assert_eq!(
            view.span().map(|span| span.name.as_str()),
            Some("model.call")
        );
        // k back up to the root, Enter collapses it.
        view.on_key(key(KeyCode::Char('k')));
        assert_eq!(view.span().map(|span| span.name.as_str()), Some("turn"));
        view.on_key(key(KeyCode::Enter));
        assert!(view.collapsed.contains("s0"));
        assert_eq!(view.rows().len(), 1, "the child is hidden while collapsed");
        // Enter again expands.
        view.on_key(key(KeyCode::Enter));
        assert_eq!(view.rows().len(), 2);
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
