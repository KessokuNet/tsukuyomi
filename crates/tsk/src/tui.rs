//! `tsk tui`: a ratatui chat window over the bot's A2A wire.
//!
//! One conversation (a contextId, defaulting to `$USER` as `ask` does),
//! streamed turn by turn: the model's answer grows in place, tool calls
//! show as cards with their arguments as they are written, and a turn that
//! spawns subagents is followed through the task ids the stream names.
//! Keys: Enter sends (or steers a running turn), Esc clears the input,
//! ↑/↓ scroll the transcript, PgUp/PgDn by page, Home/End to the ends,
//! Ctrl-C or q quits.

use std::collections::HashSet;
use std::io;
use std::time::Duration;

use a2a::StreamResponse;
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
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use serde_json::Value;
use stable_eyre::eyre::{Context, Result, eyre};
use tokio::sync::mpsc;

use crate::client::Client;
use crate::trace::{Frame, Sse};
use crate::trace_state::TraceStore;

const TICK: Duration = Duration::from_millis(100);
const PAGE: usize = 10;
const RECONNECT_DELAY: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    User,
    Assistant,
    System,
}

#[derive(Clone)]
struct ToolCall {
    name: String,
    args: String,
    done: bool,
    id: Option<String>,
}

#[derive(Clone)]
struct Message {
    role: Role,
    text: String,
    reasoning: String,
    tools: Vec<ToolCall>,
    streaming: bool,
}

impl Message {
    fn user(text: String) -> Self {
        Self {
            role: Role::User,
            text,
            reasoning: String::new(),
            tools: Vec::new(),
            streaming: false,
        }
    }
    fn assistant() -> Self {
        Self {
            role: Role::Assistant,
            text: String::new(),
            reasoning: String::new(),
            tools: Vec::new(),
            streaming: true,
        }
    }
    fn system(text: String) -> Self {
        Self {
            role: Role::System,
            text,
            reasoning: String::new(),
            tools: Vec::new(),
            streaming: false,
        }
    }
}

enum AppEvent {
    Stream(StreamResponse),
    Error(String),
    Done,
    Steered(String),
    Wake {
        user: Option<String>,
        assistant: String,
        tools: Vec<ToolCall>,
    },
}

struct App {
    client: Client,
    context: String,
    messages: Vec<Message>,
    input: String,
    scroll_up: usize,
    busy: bool,
    status: String,
    current_task: Option<String>,
    history: Vec<String>,
    history_pos: Option<usize>,
    rx: mpsc::UnboundedReceiver<AppEvent>,
    tx: mpsc::UnboundedSender<AppEvent>,
    quit: bool,
}

impl App {
    fn new(client: Client, context: String) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let ctx = context.clone();
        Self {
            client,
            context: ctx.clone(),
            messages: vec![Message::system(format!(
                "chatting in context `{ctx}`; type a message, Enter to send"
            ))],
            input: String::new(),
            scroll_up: 0,
            busy: false,
            status: "ready".to_string(),
            current_task: None,
            history: Vec::new(),
            history_pos: None,
            rx,
            tx,
            quit: false,
        }
    }

    fn submit(&mut self) {
        let text = self.input.trim().to_string();
        if text.is_empty() {
            return;
        }
        self.history.push(text.clone());
        self.history_pos = None;
        self.input.clear();
        self.messages.push(Message::user(text.clone()));
        self.messages.push(Message::assistant());
        self.busy = true;
        self.status = "streaming…".to_string();
        self.scroll_up = 0;

        let client = self.client.clone();
        let context = self.context.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let mut attempt = 0;
            loop {
                attempt += 1;
                match client.streaming_response(&context, &text).await {
                    Ok(response) => {
                        let mut sse = Sse::default();
                        let mut response = response;
                        let mut dropped = false;
                        loop {
                            match response.chunk().await {
                                Ok(Some(bytes)) => {
                                    let chunk_text = String::from_utf8_lossy(&bytes);
                                    for frame in sse.feed(&chunk_text) {
                                        if let Some(sr) = parse_frame(&frame) {
                                            let _ = tx.send(AppEvent::Stream(sr));
                                        }
                                    }
                                }
                                Ok(None) => break,
                                Err(error) => {
                                    dropped = true;
                                    let _ = tx.send(AppEvent::Error(format!("stream dropped: {error}")));
                                    break;
                                }
                            }
                        }
                        if !dropped {
                            for frame in sse.finish() {
                                if let Some(sr) = parse_frame(&frame) {
                                    let _ = tx.send(AppEvent::Stream(sr));
                                }
                            }
                            let _ = tx.send(AppEvent::Done);
                            return;
                        }
                        // Dropped mid-stream: do not retry (would duplicate the turn);
                        // surface the error and finish.
                        let _ = tx.send(AppEvent::Error(
                            "stream dropped mid-turn; the turn may still be running on the bot"
                                .to_string(),
                        ));
                        let _ = tx.send(AppEvent::Done);
                        return;
                    }
                    Err(error) => {
                        if attempt >= 3 {
                            let _ = tx.send(AppEvent::Error(error));
                            let _ = tx.send(AppEvent::Done);
                            return;
                        }
                        let _ = tx.send(AppEvent::Error(format!("connect failed (retrying): {error}")));
                        tokio::time::sleep(RECONNECT_DELAY).await;
                        continue;
                    }
                }
            }
        });
    }

    fn steer(&mut self) {
        let text = self.input.trim().to_string();
        if text.is_empty() {
            return;
        }
        let Some(task) = self.current_task.clone() else {
            self.messages
                .push(Message::system("no running task to steer".to_string()));
            return;
        };
        self.input.clear();
        self.messages.push(Message::user(text.clone()));
        self.status = "steering…".to_string();
        let client = self.client.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            match client.steer(&task, &text).await {
                Ok(answer) => {
                    let reply = if answer.text.trim().is_empty() {
                        format!(
                            "steered task {} ({})",
                            answer.task_id.as_deref().unwrap_or(&task),
                            answer.state.as_deref().unwrap_or("working")
                        )
                    } else {
                        answer.text
                    };
                    let _ = tx.send(AppEvent::Steered(reply));
                }
                Err(error) => {
                    let _ = tx.send(AppEvent::Error(error));
                }
            }
        });
    }

    fn handle_event(&mut self, event: AppEvent) {
        match event {
            AppEvent::Stream(sr) => self.handle_stream(sr),
            AppEvent::Error(error) => {
                self.status = format!("error: {error}");
                if let Some(msg) = self.messages.last_mut()
                    && msg.streaming
                {
                    if msg.text.is_empty() {
                        msg.text = format!("[error] {error}");
                    }
                    msg.streaming = false;
                }
            }
            AppEvent::Done => {
                self.busy = false;
                self.status = "ready".to_string();
                if let Some(msg) = self.messages.last_mut()
                    && msg.streaming
                {
                    msg.streaming = false;
                }
            }
            AppEvent::Steered(text) => {
                self.messages.push(Message::assistant());
                if let Some(msg) = self.messages.last_mut() {
                    msg.text = text;
                    msg.streaming = false;
                }
                self.busy = false;
                self.status = "ready".to_string();
            }
            AppEvent::Wake { user, assistant, tools } => {
                if assistant.trim().is_empty() && user.is_none() {
                    return;
                }
                let dup_assistant = !assistant.trim().is_empty()
                    && self
                        .messages
                        .iter()
                        .rev()
                        .any(|m| matches!(m.role, Role::Assistant) && m.text == assistant);
                if !assistant.trim().is_empty() && !dup_assistant {
                    if let Some(u) = user {
                        let dup_user = self
                            .messages
                            .iter()
                            .rev()
                            .any(|m| matches!(m.role, Role::User) && m.text == u);
                        if !dup_user {
                            self.messages.push(Message::user(u));
                        }
                    }
                    let mut msg = Message::assistant();
                    msg.text = assistant;
                    msg.tools = tools;
                    msg.streaming = false;
                    self.messages.push(msg);
                } else if let Some(u) = user {
                    let dup_user = self
                        .messages
                        .iter()
                        .rev()
                        .any(|m| matches!(m.role, Role::User) && m.text == u);
                    if !dup_user {
                        self.messages.push(Message::user(u));
                    }
                }
            }
        }
    }

    fn handle_stream(&mut self, sr: StreamResponse) {
        match sr {
            StreamResponse::Task(task) => {
                self.current_task = Some(task.id.clone());
                self.status = format!("task {} {:?}", task.id, task.status.state);
            }
            StreamResponse::StatusUpdate(update) => {
                let state = format!("{:?}", update.status.state).to_lowercase();
                self.status = format!("{} · {}", update.task_id, state);
                if matches!(
                    update.status.state,
                    a2a::TaskState::Completed
                        | a2a::TaskState::Failed
                        | a2a::TaskState::Canceled
                ) {
                    self.busy = false;
                }
                if let Some(message) = &update.status.message {
                    let text = message
                        .parts
                        .iter()
                        .filter_map(|p| p.content.as_text())
                        .collect::<Vec<_>>()
                        .join("\n");
                    if !text.is_empty() {
                        if let Some(msg) = self.last_assistant_mut() {
                            if msg.text.trim().is_empty() {
                                msg.text = text;
                            }
                        }
                    }
                }
                if matches!(
                    update.status.state,
                    a2a::TaskState::Completed
                        | a2a::TaskState::Failed
                        | a2a::TaskState::Canceled
                ) {
                    if let Some(msg) = self.last_assistant_mut() {
                        msg.streaming = false;
                    }
                }
            }
            StreamResponse::ArtifactUpdate(update) => {
                let artifact = &update.artifact;
                let id = artifact.artifact_id.clone();
                let name = artifact
                    .name
                    .clone()
                    .unwrap_or_else(|| id.clone());
                let append = update.append.unwrap_or(false);
                let last = update.last_chunk.unwrap_or(false);
                let text = artifact
                    .parts
                    .iter()
                    .filter_map(|p| p.content.as_text())
                    .collect::<Vec<_>>()
                    .join("");
                let Some(msg) = self.last_assistant_mut() else {
                    return;
                };
                if id == "answer" {
                    if last {
                        if !text.is_empty() {
                            msg.text = text;
                        }
                    } else if append {
                        msg.text.push_str(&text);
                    } else if msg.text.is_empty() {
                        msg.text = text;
                    } else {
                        msg.text.push('\n');
                        msg.text.push_str(&text);
                    }
                } else if id == "reasoning" {
                    if append {
                        msg.reasoning.push_str(&text);
                    } else if msg.reasoning.is_empty() {
                        msg.reasoning = text;
                    } else {
                        msg.reasoning.push('\n');
                        msg.reasoning.push_str(&text);
                    }
                } else {
                    // tool call artifact
                    if let Some(tc) = msg.tools.iter_mut().find(|t| t.id.as_deref() == Some(&id) || t.name == name && t.args.is_empty()) {
                        if append {
                            tc.args.push_str(&text);
                        } else if tc.args.is_empty() {
                            tc.args = text;
                        } else {
                            tc.args = text;
                        }
                        if last {
                            tc.done = true;
                        }
                    } else {
                        msg.tools.push(ToolCall {
                            name,
                            args: text,
                            done: last,
                            id: Some(id),
                        });
                    }
                }
            }
            StreamResponse::Message(message) => {
                let text = message
                    .parts
                    .iter()
                    .filter_map(|p| p.content.as_text())
                    .collect::<Vec<_>>()
                    .join("\n");
                if !text.is_empty() {
                    if let Some(msg) = self.last_assistant_mut() {
                        if msg.text.trim().is_empty() {
                            msg.text = text;
                        }
                        msg.streaming = false;
                    }
                }
            }
        }
    }

    fn last_assistant_mut(&mut self) -> Option<&mut Message> {
        // Prefer a streaming assistant message; fall back to the last assistant.
        for i in (0..self.messages.len()).rev() {
            if matches!(self.messages[i].role, Role::Assistant) && self.messages[i].streaming {
                return Some(&mut self.messages[i]);
            }
        }
        for i in (0..self.messages.len()).rev() {
            if matches!(self.messages[i].role, Role::Assistant) {
                return Some(&mut self.messages[i]);
            }
        }
        None
    }

    fn on_key(&mut self, key: KeyEvent) {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c') | KeyCode::Char('C'))
        {
            self.quit = true;
            return;
        }
        match key.code {
            KeyCode::Enter => {
                if self.busy {
                    self.steer();
                } else {
                    self.submit();
                }
            }
            KeyCode::Esc => self.input.clear(),
            KeyCode::Char(c) => self.input.push(c),
            KeyCode::Backspace => {
                self.input.pop();
            }
            KeyCode::Up => {
                if !self.history.is_empty() {
                    let pos = self.history_pos.unwrap_or(self.history.len());
                    if pos > 0 {
                        let new_pos = pos - 1;
                        self.history_pos = Some(new_pos);
                        self.input = self.history[new_pos].clone();
                    }
                } else {
                    self.scroll_by(1);
                }
            }
            KeyCode::Down => {
                if let Some(pos) = self.history_pos {
                    if pos + 1 < self.history.len() {
                        self.history_pos = Some(pos + 1);
                        self.input = self.history[pos + 1].clone();
                    } else {
                        self.history_pos = None;
                        self.input.clear();
                    }
                } else {
                    self.scroll_by(-1);
                }
            }
            KeyCode::PageUp => self.scroll_by(PAGE as isize),
            KeyCode::PageDown => self.scroll_by(-(PAGE as isize)),
            KeyCode::Home => self.scroll_up = usize::MAX,
            KeyCode::End => self.scroll_up = 0,
            _ => {}
        }
    }

    fn scroll_by(&mut self, step: isize) {
        if step > 0 {
            self.scroll_up = self.scroll_up.saturating_add(step as usize);
        } else {
            self.scroll_up = self.scroll_up.saturating_sub((-step) as usize);
        }
    }

    fn on_mouse(&mut self, kind: MouseEventKind) {
        match kind {
            MouseEventKind::ScrollUp => self.scroll_by(3),
            MouseEventKind::ScrollDown => self.scroll_by(-3),
            _ => {}
        }
    }
}

fn parse_frame(frame: &Frame) -> Option<StreamResponse> {
    let body: Value = serde_json::from_str(&frame.data).ok()?;
    // The bot streams JSON-RPC? Actually SSE data is StreamResponse? The a2a
    // server sends SSE with data: JSON StreamResponse. But our client POST
    // returns? Need check. The SDK's SSE wraps JSON-RPC? Let's handle both.
    if let Ok(sr) = serde_json::from_value::<StreamResponse>(body.clone()) {
        return Some(sr);
    }
    // JSON-RPC envelope with result
    if let Some(result) = body.get("result") {
        if let Ok(sr) = serde_json::from_value::<StreamResponse>(result.clone()) {
            return Some(sr);
        }
    }
    None
}

fn transcript_lines(app: &App) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for msg in &app.messages {
        let (label, style) = match msg.role {
            Role::User => ("you", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Role::Assistant => ("assistant", Style::default().fg(Color::Green).add_modifier(Modifier::BOLD)),
            Role::System => ("·", Style::default().add_modifier(Modifier::DIM)),
        };
        // header line
        lines.push(Line::from(Span::styled(format!("{label}:"), style)));
        if msg.role == Role::Assistant && !msg.reasoning.is_empty() {
            lines.push(Line::from(Span::styled(
                "  (thinking…)",
                Style::default().add_modifier(Modifier::DIM | Modifier::ITALIC),
            )));
            for rl in msg.reasoning.lines() {
                lines.push(Line::from(Span::styled(
                    format!("  {rl}"),
                    Style::default().add_modifier(Modifier::DIM),
                )));
            }
        }
        for text_line in msg.text.lines() {
            lines.push(Line::from(format!("  {text_line}")));
        }
        if msg.text.is_empty() && msg.streaming {
            lines.push(Line::from(Span::styled(
                "  …",
                Style::default().add_modifier(Modifier::DIM),
            )));
        }
        for tc in &msg.tools {
            let status = if tc.done { "done" } else { "running" };
            let header_style = if tc.done {
                Style::default().add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)
            };
            lines.push(Line::from(Span::styled(
                format!("  tool {} ({})", tc.name, status),
                header_style,
            )));
            if !tc.args.is_empty() {
                // show a compact preview
                let preview: String = tc.args.chars().take(200).collect();
                for pl in preview.lines().take(5) {
                    lines.push(Line::from(Span::styled(
                        format!("    {pl}"),
                        Style::default().add_modifier(Modifier::DIM),
                    )));
                }
            }
        }
        if msg.streaming {
            lines.push(Line::from(Span::styled(
                "  ▌",
                Style::default().add_modifier(Modifier::DIM),
            )));
        }
        lines.push(Line::from(""));
    }
    if lines.is_empty() {
        lines.push(Line::from("(no messages yet)"));
    }
    lines
}

pub async fn run(client: Client, context: Option<String>) -> Result<()> {
    let context = context.unwrap_or_else(crate::default_context);
    let _guard = Restore::enter().context("entering the terminal")?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout())).context("creating the terminal")?;
    let watcher_client = client.clone();
    let watcher_context = context.clone();
    let mut app = App::new(client, context);
    // Follow the trace stream so wake turns (subagent completions) reach
    // this window, not just turns the user starts.
    {
        let client = watcher_client;
        let context = watcher_context;
        let tx = app.tx.clone();
        tokio::spawn(async move {
            let conv = format!("a2a:{context}");
            let mut seen: HashSet<String> = HashSet::new();
            loop {
                let mut response = match client.trace_response(None, Some(20)).await {
                    Ok(r) => r,
                    Err(_) => {
                        tokio::time::sleep(RECONNECT_DELAY).await;
                        continue;
                    }
                };
                let mut store = TraceStore::default();
                let mut sse = Sse::default();
                let mut stream_done = false;
                let replay_start = std::time::Instant::now();
                while !stream_done {
                    match response.chunk().await {
                        Ok(Some(bytes)) => {
                            let text = String::from_utf8_lossy(&bytes);
                            for frame in sse.feed(&text) {
                                let body: Value =
                                    serde_json::from_str(&frame.data).unwrap_or(Value::Null);
                                let kind = frame
                                    .event
                                    .clone()
                                    .filter(|k| !k.is_empty())
                                    .or_else(|| {
                                        body.get("type")
                                            .and_then(Value::as_str)
                                            .map(str::to_string)
                                    });
                                if let Some(kind) = kind {
                                    store.apply(&kind, &body);
                                }
                                let replaying = replay_start.elapsed() < Duration::from_secs(2);
                                for ep in store.episodes() {
                                    if ep.ended()
                                        && ep.conversation.as_deref() == Some(&conv)
                                    {
                                        if replaying {
                                            seen.insert(ep.started_at.clone());
                                        } else if !seen.contains(&ep.started_at) {
                                            seen.insert(ep.started_at.clone());
                                            let (user, assistant, tools) = extract_episode(ep);
                                            let _ = tx.send(AppEvent::Wake {
                                                user,
                                                assistant,
                                                tools,
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        Ok(None) => {
                            for frame in sse.finish() {
                                let body: Value =
                                    serde_json::from_str(&frame.data).unwrap_or(Value::Null);
                                let kind = frame
                                    .event
                                    .clone()
                                    .filter(|k| !k.is_empty())
                                    .or_else(|| {
                                        body.get("type")
                                            .and_then(Value::as_str)
                                            .map(str::to_string)
                                    });
                                if let Some(kind) = kind {
                                    store.apply(&kind, &body);
                                }
                            }
                            stream_done = true;
                        }
                        Err(_) => {
                            stream_done = true;
                        }
                    }
                }
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        });
    }
    let mut keys = EventStream::new();
    let mut keys_done = false;
    let mut tick = tokio::time::interval(TICK);
    loop {
        terminal.draw(|frame| draw(frame, &app)).context("drawing")?;
        if app.quit {
            break;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => { app.quit = true; }
            key = keys.next(), if !keys_done => {
                match key {
                    Some(Ok(Event::Key(k))) if k.kind != KeyEventKind::Release => app.on_key(k),
                    Some(Ok(Event::Mouse(m))) => app.on_mouse(m.kind),
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => keys_done = true,
                }
            }
            _ = tick.tick() => {}
            ev = app.rx.recv() => {
                if let Some(ev) = ev { app.handle_event(ev); }
            }
        }
    }
    Ok(())
}

fn draw(frame: &mut ratatui::Frame<'_>, app: &App) {
    let area = frame.area();
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(0), Constraint::Length(3), Constraint::Length(1)])
        .split(area);

    let lines = transcript_lines(app);
    let height = chunks[0].height as usize;
    let offset = lines.len().saturating_sub(height.saturating_add(app.scroll_up));
    let end = (offset + height).min(lines.len());
    frame.render_widget(Paragraph::new(lines[offset..end].to_vec()).wrap(Wrap { trim: false }), chunks[0]);

    let input_block = Block::default().borders(Borders::ALL).title("input (Enter send, Esc clear)");
    let input = Paragraph::new(app.input.as_str()).block(input_block);
    frame.render_widget(input, chunks[1]);

    let cursor_x = chunks[1]
        .x
        .saturating_add(1)
        .saturating_add(app.input.len() as u16);
    let cursor_y = chunks[1].y.saturating_add(1);
    if cursor_x < chunks[1].x + chunks[1].width {
        frame.set_cursor_position((cursor_x, cursor_y));
    }

    let footer = format!(
        "ctx={} · {} · {} msgs · scroll {} · Ctrl-C/q quit",
        app.context, app.status, app.messages.len(), app.scroll_up
    );
    frame.render_widget(Paragraph::new(footer), chunks[2]);
}

struct Restore(bool);
impl Restore {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        match execute!(io::stdout(), EnterAlternateScreen, EnableMouseCapture) {
            Ok(()) => Ok(Self(true)),
            Err(e) => { let _ = disable_raw_mode(); Err(e) }
        }
    }
}
impl Drop for Restore {
    fn drop(&mut self) {
        if !self.0 { return; }
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), DisableMouseCapture, LeaveAlternateScreen);
    }
}

fn extract_episode(ep: &crate::trace_state::Episode) -> (Option<String>, String, Vec<ToolCall>) {
    let mut user = None;
    let mut assistant = String::new();
    let mut tools = Vec::new();
    for span in &ep.spans {
        if span.name == "arrival" && span.finished {
            if let Some(t) = span.attributes.get("arrival.text").and_then(Value::as_str) {
                user = Some(t.to_string());
            }
        }
        if span.name == "model.call" && span.finished {
            if let Some(t) = span.attributes.get("model.reply").and_then(Value::as_str) {
                assistant = t.to_string();
            }
        }
        if span.name == "tool.call" && span.finished {
            let name = span
                .attributes
                .get("tool.name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let args = span
                .attributes
                .get("tool.args")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            tools.push(ToolCall {
                name,
                args,
                done: true,
                id: None,
            });
        }
    }
    (user, assistant, tools)
}
trait PartText {
    fn as_text(&self) -> Option<String>;
}
impl PartText for a2a::PartContent {
    fn as_text(&self) -> Option<String> {
        match self {
            a2a::PartContent::Text(t) => Some(t.clone()),
            _ => None,
        }
    }
}
