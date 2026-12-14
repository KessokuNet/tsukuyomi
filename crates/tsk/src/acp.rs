//! The ACP shim: an editor-facing agent on stdio whose session is a bot
//! conversation over A2A.
//!
//! ```text
//! editor ── ACP (stdio) ──▶ tsk acp ── A2A SendMessage ──▶ the bot
//! ```
//!
//! This is the other ACP bridge in the workspace, pointed at the A2A wire
//! instead of the bot's web place: `tsukuyomi-acp` speaks to a pots session
//! and streams the turn as it happens, while this shim holds no session of
//! its own either — a session is a `contextId` on the bot, derived from the
//! working directory (or pinned with `--context`), so the same directory
//! reopens the same conversation after a restart of either end. A prompt
//! is one blocking `SendMessage`; its answer arrives as one
//! `agent_message_chunk` when the turn ends (streaming the turn's
//! fragments is a later step, as is replaying history on `session/load`,
//! which is not advertised: the A2A wire here has no transcript read).
//! `session/cancel` stops waiting — the request is dropped, the bot's
//! turn runs to its end on the server, exactly as with the other bridge.
//!
//! Nothing but ACP frames goes to stdout; the log goes to stderr.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema as acp;
use agent_client_protocol::{Agent, ConnectTo, Error as AcpError};

use crate::client::Client;

/// How long a prompt may wait for its turn before the shim stops waiting,
/// in seconds: the same bound the other bridge uses. The bot's turn is not
/// stopped by it; this process only stops following.
pub const DEFAULT_TURN_TIMEOUT_SECS: u64 = 30 * 60;

/// The ACP agent: `initialize`, `session/new`, `session/prompt`,
/// `session/cancel`, over one A2A client.
pub struct Server {
    client: Arc<Client>,
    /// A context every session is pinned to (`--context`), when given.
    context: Option<String>,
    turn_timeout: Duration,
    live: Mutex<HashMap<String, Arc<Live>>>,
}

/// One session this connection has in play.
struct Live {
    /// The bot conversation this session is: its contextId, which is also
    /// the ACP session id handed to the client.
    context_id: String,
    /// The current turn's cancel flag; a fresh one starts with every prompt.
    cancel: Mutex<Arc<Cancel>>,
    /// Held for as long as a prompt is being followed.
    busy: tokio::sync::Mutex<()>,
}

impl Live {
    fn new(context_id: String) -> Self {
        Self {
            context_id,
            cancel: Mutex::new(Arc::new(Cancel::default())),
            busy: tokio::sync::Mutex::new(()),
        }
    }

    /// Start a new turn: a fresh cancel flag, so a cancel that arrived for
    /// the previous turn cannot cancel this one.
    fn begin(&self) -> Arc<Cancel> {
        let cancel = Arc::new(Cancel::default());
        *self.cancel.lock().expect("the cancel flag is not poisoned") = cancel.clone();
        cancel
    }

    fn cancel(&self) -> Arc<Cancel> {
        self.cancel
            .lock()
            .expect("the cancel flag is not poisoned")
            .clone()
    }
}

/// A turn's cancellation, as a flag a notifier wakes.
#[derive(Default)]
struct Cancel {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl Cancel {
    fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        self.notify.notified().await;
    }
}

impl Server {
    /// A shim over `client`: sessions derive their context from the working
    /// directory, or use `context` when one is pinned.
    pub fn new(client: Client, context: Option<String>, turn_timeout: Duration) -> Self {
        Self {
            client: Arc::new(client),
            context,
            turn_timeout,
            live: Mutex::new(HashMap::new()),
        }
    }

    /// Run the connection on `transport` until it closes.
    pub async fn serve<C>(self, transport: C) -> Result<(), AcpError>
    where
        C: ConnectTo<Agent> + 'static,
    {
        let server = Arc::new(self);
        Agent
            .v1()
            .name("tsk")
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::InitializeRequest, responder, _cx| {
                        responder.respond(server.initialize(request))
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::NewSessionRequest, responder, _cx| {
                        server.new_session(request, responder)
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                {
                    let server = server.clone();
                    async move |request: acp::PromptRequest, responder, cx| {
                        server.prompt(request, responder, cx)
                    }
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_notification(
                {
                    let server = server.clone();
                    async move |notification: acp::CancelNotification, _cx| {
                        server.cancel(&notification);
                        Ok(())
                    }
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_to(transport)
            .await
    }

    /// What this shim can do, in the client's vocabulary. `loadSession` is
    /// not advertised: there is no transcript to replay over this wire.
    fn initialize(&self, request: acp::InitializeRequest) -> acp::InitializeResponse {
        acp::InitializeResponse::new(request.protocol_version).agent_info(
            acp::Implementation::new("tsk", env!("CARGO_PKG_VERSION"))
                .title("tsukuyomi, through A2A"),
        )
    }

    /// The session a working directory is, registered for prompts. A
    /// directory already open keeps its live turn state.
    fn new_session(
        &self,
        request: acp::NewSessionRequest,
        responder: agent_client_protocol::v1::Responder<acp::NewSessionResponse>,
    ) -> Result<(), AcpError> {
        let context_id = match &self.context {
            Some(context) => context.clone(),
            None => context_for_cwd(&request.cwd),
        };
        let id = context_id.clone();
        self.live
            .lock()
            .expect("the session map is not poisoned")
            .entry(id.clone())
            .or_insert_with(|| Arc::new(Live::new(context_id)));
        responder.respond(acp::NewSessionResponse::new(acp::SessionId::new(id)))
    }

    /// Follow a prompt's turn, and answer when it ends.
    ///
    /// The work is spawned rather than done in the handler: a handler that
    /// awaited the turn would hold the connection's dispatch loop, and the
    /// client's own `session/cancel` would wait behind a turn that takes
    /// minutes.
    fn prompt(
        &self,
        request: acp::PromptRequest,
        responder: agent_client_protocol::v1::Responder<acp::PromptResponse>,
        cx: ConnectionTo<agent_client_protocol::Client>,
    ) -> Result<(), AcpError> {
        let id = request.session_id.0.to_string();
        let live = self
            .live
            .lock()
            .expect("the session map is not poisoned")
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid(format!("no session `{id}`: call session/new first")))?;
        let text = prompt_text(&request.prompt);
        if text.trim().is_empty() {
            return Err(invalid("the prompt is empty: send a text block"));
        }
        let client = self.client.clone();
        let timeout = self.turn_timeout;
        let session = request.session_id.clone();
        let sender = cx.clone();
        cx.spawn(async move {
            let answer = follow(&client, &session, &live, text, timeout, &sender).await;
            responder.respond_with_result(answer)
        })?;
        Ok(())
    }

    /// Stop waiting for the turn in `notification.session_id`.
    fn cancel(&self, notification: &acp::CancelNotification) {
        let id = notification.session_id.0.to_string();
        let live = self
            .live
            .lock()
            .expect("the session map is not poisoned")
            .get(&id)
            .cloned();
        if let Some(live) = live {
            live.cancel().cancel();
        }
    }
}

/// Send a prompt to the bot and show its answer when the turn ends.
async fn follow(
    client: &Client,
    session_id: &acp::SessionId,
    live: &Arc<Live>,
    text: String,
    timeout: Duration,
    cx: &ConnectionTo<agent_client_protocol::Client>,
) -> Result<acp::PromptResponse, AcpError> {
    // One prompt at a time per session, as the bot's context runs one turn
    // at a time: a second prompt is refused, not queued here.
    let _busy = live
        .busy
        .try_lock()
        .map_err(|_| invalid("a turn is already running in this session; cancel it first"))?;
    let cancel = live.begin();
    let cancelled = cancel.cancelled();
    tokio::pin!(cancelled);
    if cancel.is_cancelled() {
        return Ok(acp::PromptResponse::new(acp::StopReason::Cancelled));
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let answer = tokio::select! {
        _ = &mut cancelled => {
            return Ok(acp::PromptResponse::new(acp::StopReason::Cancelled));
        }
        _ = tokio::time::sleep_until(deadline) => {
            cx.send_notification(chunk_notification(
                session_id,
                format!(
                    "tsk stopped waiting after {} minutes. The turn is still running in context `{}`; its answer will be in that conversation.",
                    timeout.as_secs() / 60,
                    live.context_id,
                ),
            ))?;
            return Ok(acp::PromptResponse::new(acp::StopReason::EndTurn));
        }
        answer = client.send(&live.context_id, &text) => answer.map_err(internal)?,
    };
    if answer.failed() {
        let reason = if answer.text.trim().is_empty() {
            format!(
                "the bot's turn ended in state `{}` with no answer text",
                answer.state.as_deref().unwrap_or("unknown")
            )
        } else {
            answer.text.clone()
        };
        return Err(internal(reason));
    }
    if !answer.text.is_empty() {
        cx.send_notification(chunk_notification(session_id, answer.text))?;
    }
    Ok(acp::PromptResponse::new(acp::StopReason::EndTurn))
}

/// The update that carries a piece of the bot's answer: the whole of it,
/// once, when the turn ends.
fn chunk_notification(session_id: &acp::SessionId, text: String) -> acp::SessionNotification {
    acp::SessionNotification::new(
        session_id.clone(),
        acp::SessionUpdate::AgentMessageChunk(acp::ContentChunk::new(acp::ContentBlock::Text(
            acp::TextContent::new(text),
        ))),
    )
}

/// The text of a prompt: its text blocks, its links, and a note for
/// anything this wire cannot carry.
fn prompt_text(blocks: &[acp::ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            acp::ContentBlock::Text(text) => Some(text.text.clone()),
            acp::ContentBlock::ResourceLink(link) => Some(link.uri.clone()),
            acp::ContentBlock::Resource(resource) => Some(format!("{:?}", resource.resource)),
            acp::ContentBlock::Image(_) | acp::ContentBlock::Audio(_) => {
                Some("[an attachment the A2A text wire cannot forward]".to_string())
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The context a working directory is: the whole path as a slug under
/// `tsk-`, so two directories that share a basename are two conversations
/// and the same directory is the same one after a restart. Punctuation
/// folds to `-`, which is the one collision left (paths differing only in
/// punctuation) — the same trade the other bridge documents for basenames.
pub fn context_for_cwd(cwd: &Path) -> String {
    let slug: String = cwd
        .to_string_lossy()
        .chars()
        .fold(String::new(), |mut slug, c| {
            if c.is_alphanumeric() {
                slug.push(c);
            } else if !slug.ends_with('-') {
                slug.push('-');
            }
            slug
        });
    let slug = slug.trim_matches('-');
    if slug.is_empty() {
        "tsk".to_string()
    } else {
        format!("tsk-{slug}")
    }
}

fn invalid(message: impl Into<String>) -> AcpError {
    AcpError::invalid_params().data(message.into())
}

fn internal(error: impl std::fmt::Display) -> AcpError {
    AcpError::internal_error().data(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_is_its_context_stably() {
        assert_eq!(
            context_for_cwd(Path::new("/home/cappy/Projects/foo")),
            "tsk-home-cappy-Projects-foo"
        );
        // The same basename elsewhere is another conversation, and the
        // same directory again is the same one.
        assert_ne!(
            context_for_cwd(Path::new("/home/cappy/Projects/foo")),
            context_for_cwd(Path::new("/var/tmp/work/foo"))
        );
        assert_eq!(context_for_cwd(Path::new("/")), "tsk");
    }

    #[test]
    fn a_prompt_reads_its_text_blocks() {
        let blocks = vec![
            acp::ContentBlock::Text(acp::TextContent::new("hello")),
            acp::ContentBlock::ResourceLink(acp::ResourceLink::new("x.rs", "file:///tmp/x.rs")),
        ];
        assert_eq!(prompt_text(&blocks), "hello\n\nfile:///tmp/x.rs");
    }
}
