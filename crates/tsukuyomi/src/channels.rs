//! One channel, one task, one turn at a time.
//!
//! A message arrives from a platform, is given an address (`discord:#12345`, `slack:C…`,
//! `telegram:1234`), becomes an event, and wakes the loop; a reply goes back the same way.
//! That address is also the A2A **context id**: the identity the loop and the store are keyed
//! by, and the `contextId` every message in the chat carries. [`ContextId`] is that string.
//!
//! Two problems this module owns, and neither is a parsing problem:
//!
//! * **one conversation per channel.** A conversation is keyed by its channel and nothing
//!   else: a Discord thread and a web page are two conversations, and neither continues the
//!   other by accident. Context crosses them because the agent goes and reads it — a tool
//!   that answers with another context's entries, the way a colleague asks what happened in
//!   the other room — not because the key quietly merged them.
//! * **a platform's limits are the platform's.** A message has a length, a file has a size,
//!   a card has a schema. Each channel type says what fits and how buttons, forms and tables
//!   travel on it; nothing above this module should know that Discord calls it a component.
//!
//! # The shard
//!
//! The rule this module exists for is that **each context is driven by its own task**: it
//! takes that context's arrivals, queues them, and runs one turn at a time, so a turn waiting
//! on a model, a tool or a person never holds up a message in another chat. One queue for
//! every chat couples all of them to the slowest one.
//!
//! What a task does with the arrivals is [`Turns`], not this module: the gate, the store write
//! and the loop belong to the implementor. The hub owns only that the turns of one context
//! happen one at a time and that nothing handed to it is dropped. Arrivals that queue up
//! while a turn runs are offered to it first ([`Steer`]), as a person reads a correction that
//! came in while they were typing; what it does not take is handed over as one batch — the
//! unread delta a turn carries — rather than replayed as one turn each. A batch nobody
//! addressed can wait for people to stop ([`Debounce`]), so a burst is judged once.
//!
//! # Who is owed the answer
//!
//! An arrival handed over with [`Hub::ask`] is owed one: the turn that consumed it says what
//! the bot answered, and the reply slot resolves with that [`Answer`]. A batch is one turn,
//! so every waiter in it gets the *same* answer, with the same id — a surface that renders
//! answers keys them by that id and shows the one turn once, however many messages it
//! answered. [`Hub::deliver`] is the same arrival with nobody waiting: a timer's note, a
//! child's result.
//!
//! [`Hub::watch`] is an ask that also sees the turn as it happens: the [`Fragment`]s the model
//! produces — text, reasoning, tool-argument fragments — reach the watcher while the turn runs,
//! and then the same [`Answer`] every waiter gets. Watching changes what leaves early, never
//! what is answered or saved, and a turn with no watcher asks the model for a complete reply
//! exactly as before.
//!
//! The platform's `messageId` is the dedupe key. An arrival whose id the context already
//! answered gets that answer again and starts no turn; one whose id is already in the batch
//! being formed joins it. Only answers are remembered — a turn that failed leaves its ids
//! free, so a retry is a real retry — and only the last [`REMEMBERED`] of them, in memory.
//!
//! The concurrency boundary is the context, and a channel's context is itself: one chat, one
//! transcript, one task. Another context is reachable by **reading** it — a tool call that
//! returns what was said there — never by binding two channels to one key.
//!
//! Not here yet: the messenger that produces arrivals (a platform connection, the address it
//! gives a message, the reply it can render), the gate that decides whether an arrival
//! deserves a turn at all, the append-only write that happens on arrival whether it does or
//! not, and the tool that reads another context.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use std::collections::VecDeque;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
pub use tsukuyomi_core::{Delta, Fragment};

/// How many arrivals one context may have waiting before its messenger is made to wait.
pub const DEFAULT_CAPACITY: usize = 64;

/// How many answered `messageId`s a context remembers, for the dedupe.
pub const REMEMBERED: usize = 256;

/// The largest inline file bytes an arrival may carry whole, in bytes: 20 MiB.
/// Past it an image degrades to its `[file: …]` line at turn start
/// (`crate::agent`), and a raw file arriving on the A2A wire is refused
/// outright (`crate::wire`) — bounded either way, never silently dropped.
pub(crate) const MAX_INLINE_FILE_BYTES: usize = 20 * 1024 * 1024;

/// The identity of a conversation: the string the loop and the store are keyed by, and the
/// A2A `contextId` every message in a channel carries — `discord:#1472633405316268043`,
/// `terminal:kaguya`.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct ContextId(#[serde(with = "arc_str")] Arc<str>);

impl ContextId {
    /// The context a channel writes into, as the messenger spells it.
    pub fn new(id: impl Into<Arc<str>>) -> Self {
        Self(id.into())
    }

    /// The id as the store and the wire take it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContextId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for ContextId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl From<&str> for ContextId {
    fn from(id: &str) -> Self {
        Self(id.into())
    }
}

impl From<String> for ContextId {
    fn from(id: String) -> Self {
        Self(id.into())
    }
}

/// Serde for [`ContextId`]'s `Arc<str>`: the string as itself.
mod arc_str {
    use std::sync::Arc;

    use serde::Deserialize as _;

    pub fn serialize<S: serde::Serializer>(
        value: &Arc<str>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(value)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Arc<str>, D::Error> {
        String::deserialize(deserializer).map(Arc::from)
    }
}

/// Who a message is between: the A2A `role`, mirrored with owned types so the
/// canonical message carries no SDK dependency (see [`Message`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum Role {
    /// Sent to the agent.
    #[default]
    User,
    /// Sent by the agent.
    Agent,
}

/// Where a file part's bytes live: inline, or at a URI the turn is told.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum FileSource {
    /// The bytes themselves.
    Bytes(Vec<u8>),
    /// A URI (a non-image attachment's URL, say) naming the bytes.
    Uri(String),
}

/// A file carried by a [`Part`]: the A2A file shape (name, media type, source).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FilePart {
    /// The file's name, when the surface that brought it has one.
    pub name: Option<String>,
    /// The file's media type, when known.
    pub mime_type: Option<String>,
    /// Where the bytes are.
    pub source: FileSource,
}

/// The image media type a filename's extension names (`png`, `jpg`/`jpeg`,
/// `gif`, `webp`, `avif`): the fallback for a surface that brings no media
/// type of its own (a Discord attachment whose `content_type` is absent),
/// consulted only when the part carries none. An extension is a filename's
/// claim, never a sniff of its bytes.
pub(crate) fn extension_mime_type(name: &str) -> Option<&'static str> {
    let extension = name.rsplit_once('.')?.1.to_ascii_lowercase();
    Some(match extension.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        _ => return None,
    })
}

/// One piece of a [`Message`]'s body: text, a file, or structured data.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Part {
    /// What the piece is.
    pub content: PartContent,
    /// Surface-local notes on this piece (an attachment's platform id, say).
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub metadata: std::collections::HashMap<String, serde_json::Value>,
}

/// What a [`Part`] is.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum PartContent {
    /// Words, verbatim.
    Text(String),
    /// A file: bytes inline or at a URI.
    File(FilePart),
    /// Structured data, told to the turn as its JSON.
    Data(serde_json::Value),
}

impl Part {
    /// A piece that is only words.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content: PartContent::Text(text.into()),
            metadata: Default::default(),
        }
    }

    /// A piece that is a file at `uri`, named and typed as the surface knows it.
    pub fn file_uri(
        uri: impl Into<String>,
        name: Option<String>,
        mime_type: Option<String>,
    ) -> Self {
        Self {
            content: PartContent::File(FilePart {
                name,
                mime_type,
                source: FileSource::Uri(uri.into()),
            }),
            metadata: Default::default(),
        }
    }

    /// A piece that is a file held inline, named and typed as the producer knows it.
    pub fn file_bytes(name: Option<String>, mime_type: Option<String>, bytes: Vec<u8>) -> Self {
        Self {
            content: PartContent::File(FilePart {
                name,
                mime_type,
                source: FileSource::Bytes(bytes),
            }),
            metadata: Default::default(),
        }
    }

    /// A piece that is structured data.
    pub fn data(value: serde_json::Value) -> Self {
        Self {
            content: PartContent::Data(value),
            metadata: Default::default(),
        }
    }
}

/// The metadata key carrying who a message is from (`{"from": "discord:@2545…"}`),
/// only ever written by a surface this process vouches for.
pub const PERSON_METADATA_KEY: &str = "from";

/// The metadata key carrying what the person is called (`{"name": "kuri"}`):
/// the name a surface resolved for [`PERSON_METADATA_KEY`]'s address, written
/// beside it so the transcript can name a speaker instead of printing an id.
/// Absent when only the address is known.
pub const NAME_METADATA_KEY: &str = "name";

/// The metadata key carrying `"addressed": false` when a message was overheard
/// rather than meant for the bot. Absent, a message is meant for it.
pub const ADDRESSED_METADATA_KEY: &str = "addressed";

/// The metadata key carrying the call id a tool-result history item answers:
/// a [`Message::history`] item sent to the agent whose text is a tool's result,
/// paired back to its call.
pub const TOOL_CALL_ID_METADATA_KEY: &str = "tool_call_id";

/// The metadata key carrying the name of the tool a tool-result history item
/// answers (see [`TOOL_CALL_ID_METADATA_KEY`]).
pub const TOOL_NAME_METADATA_KEY: &str = "tool_name";

/// The metadata key carrying an assistant history item's tool calls: a list
/// of `{"id", "name", "arguments"}` objects, as the wire that replayed them
/// presented them.
pub const TOOL_CALLS_METADATA_KEY: &str = "tool_calls";

/// One thing that arrived for a context: a message, a button, a timer, a child's answer.
///
/// This is the canonical internal message, A2A-shaped with owned types (no SDK
/// dependency here): `role`, `parts` (text / file / data), `context_id`,
/// `task_id` / `reference_task_ids`, `message_id`, `metadata` and
/// `extensions`. Every surface funnels through it — Discord and the terminal
/// build it directly, the A2A wire converts an SDK `Message` into it one
/// field at a time (`crate::wire`), and the hub, judge, recall and agent read
/// it. Platform facts that A2A has no field for ride in `metadata` under
/// [`PERSON_METADATA_KEY`] and [`ADDRESSED_METADATA_KEY`]; attachments are
/// file parts. `offered`, `tool_answers` and `withheld` are not A2A fields:
/// are not A2A fields:
/// they are the tool contract between a surface and the turn — a sender's
/// own tools and their answers, the agent's tools this turn must not
/// offer, and the turns before this one the sender replayed — carried
/// beside the A2A core because they are this process's contract with its
/// callers, not a wire message's content.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Message {
    /// Who sent it.
    pub role: Role,
    /// The body, in the order it was said.
    pub parts: Vec<Part>,
    /// The platform's id for it, when it has one: the dedupe key, so a retried send is the
    /// same arrival rather than a second turn. A2A requires one; internal
    /// producers with no platform id (a timer, a test) leave it `None`, and
    /// the hub then dedupes nothing for it, as it always has.
    pub message_id: Option<String>,
    /// The conversation it belongs to, once a wire has named it. The hub is
    /// handed the context beside the message; this is the message's own copy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_id: Option<ContextId>,
    /// The task it belongs to, when it continues one. For a spawned task
    /// this is a steer (`TaskTools::steer`): the running turn reads it at
    /// its next step boundary, or the runner awaits it as a continuation
    /// turn; an ended task is refused one, never silently continued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Tasks whose earlier work this message builds on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reference_task_ids: Vec<String>,
    /// Extension metadata: who it is from and whether it was addressed to the
    /// bot ([`PERSON_METADATA_KEY`], [`ADDRESSED_METADATA_KEY`]), and whatever
    /// the next such fact turns out to be.
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub metadata: std::collections::HashMap<String, serde_json::Value>,
    /// Extension URIs relevant to this message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<String>,
    /// Tools the sender brings for the model to call itself, answered by the
    /// sender: advertised to this turn's run beside the agent's own, and
    /// never executed by the agent's host. Empty on every wire that brings
    /// no tools of its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub offered: Vec<tsukuyomi_core::ToolDef>,
    /// Results for tool calls a suspended run is waiting on, as
    /// `(call id, output text)`: answered into that run by call id when its
    /// turn resumes, as any executed tool's result is read. Empty unless
    /// the sender is answering calls earlier turns of its own presented.
    /// Answers arriving where no run is waiting are replayed history and
    /// are embedded in the turn's prompt at the agent, not run into a
    /// checkpoint and not failing the turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_answers: Vec<(String, String)>,
    /// Names of the agent's own tools this turn must not offer, and must not
    /// run if called anyway: the surface withholds them because their
    /// results could not reach this conversation's caller (the OpenAI wires
    /// withhold `task` — a spawned task would work in the background of a
    /// conversation nobody is watching). Empty on every wire that withholds
    /// nothing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub withheld: Vec<String>,
    /// The turns before this one, as the sender replayed them: a stateless
    /// surface (the OpenAI wires) carries its whole history this way, each
    /// item a canonical message of its own — `User` for what was sent to the
    /// agent, `Agent` for what it answered, a `User` item answering a call
    /// (see [`TOOL_CALL_ID_METADATA_KEY`]) for a tool result. The agent
    /// seeds the run's history with them verbatim, so the prompt grows by
    /// turns and its prefix stands still across requests, instead of the
    /// whole replay being re-told as one merged message every time. Empty
    /// on every wire that keeps its conversations server-side, where the
    /// store's transcript is the history.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<Message>,
}

impl Message {
    /// A message that is only text: a timer's note, or a test's message.
    pub fn say(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            parts: vec![Part::text(text)],
            message_id: None,
            context_id: None,
            task_id: None,
            reference_task_ids: Vec::new(),
            metadata: Default::default(),
            extensions: Vec::new(),
            offered: Vec::new(),
            tool_answers: Vec::new(),
            withheld: Vec::new(),
            history: Vec::new(),
        }
    }

    /// Who it is from, as an address such as `discord:@254542844197470209`.
    /// `None` for a timer, a routine or a bus message, which are the bot's own.
    pub fn person(&self) -> Option<&str> {
        self.metadata
            .get(PERSON_METADATA_KEY)
            .and_then(serde_json::Value::as_str)
    }

    /// What the person is called, when the surface resolved a name: a name, not
    /// an address. `None` when only the address is known.
    pub fn name(&self) -> Option<&str> {
        self.metadata
            .get(NAME_METADATA_KEY)
            .and_then(serde_json::Value::as_str)
            .filter(|name| !name.trim().is_empty())
    }

    /// What a line naming this message's speaker should say: the name the
    /// surface resolved, else the address.
    pub fn speaker(&self) -> Option<&str> {
        self.name().or(self.person())
    }

    /// Whether it was meant for the bot: a DM, a mention, a click on its own
    /// component, or anything on a wire that is talking to the bot. A message
    /// it only overheard is not, and waits on the judge.
    pub fn addressed(&self) -> bool {
        self.metadata
            .get(ADDRESSED_METADATA_KEY)
            .and_then(serde_json::Value::as_bool)
            != Some(false)
    }

    /// What the turn is told, verbatim: the parts in order, one per line —
    /// text as it was said, data as its JSON, a file as the line naming it
    /// (its name, type and where it is; its bytes are not dumped into the
    /// prompt).
    pub fn text(&self) -> String {
        parts_text(&self.parts)
    }

    /// The same message, overheard rather than meant for the bot.
    pub fn overheard(mut self) -> Self {
        self.metadata
            .insert(ADDRESSED_METADATA_KEY.to_string(), false.into());
        self
    }

    /// The same message with the platform's id attached.
    pub fn identified(mut self, message_id: impl Into<String>) -> Self {
        self.message_id = Some(message_id.into());
        self
    }

    /// The same message with the person it came from.
    pub fn by(mut self, person: impl Into<String>) -> Self {
        self.metadata
            .insert(PERSON_METADATA_KEY.to_string(), person.into().into());
        self
    }

    /// The same message with the name the person is called.
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.metadata
            .insert(NAME_METADATA_KEY.to_string(), name.into().into());
        self
    }
}

/// The parts as one text, in order (see [`Message::text`]): the projection a
/// text-only surface sends, and the text a recorded send keeps.
pub(crate) fn parts_text(parts: &[Part]) -> String {
    parts.iter().map(part_text).collect::<Vec<_>>().join("\n")
}

/// One part as the turn is told it (see [`Message::text`]).
pub(crate) fn part_text(part: &Part) -> String {
    match &part.content {
        PartContent::Text(text) => text.clone(),
        PartContent::Data(value) => value.to_string(),
        PartContent::File(file) => {
            let name = file.name.as_deref().unwrap_or("unnamed");
            let mime = file
                .mime_type
                .as_deref()
                .map(|mime| format!(" ({mime})"))
                .unwrap_or_default();
            match &file.source {
                FileSource::Uri(uri) => format!("[file: {name}{mime} {uri}]"),
                FileSource::Bytes(bytes) => format!("[file: {name}{mime} {} bytes]", bytes.len()),
            }
        }
    }
}

/// Why a turn failed, as the turn wants it said in the log.
pub type TurnError = Box<dyn std::error::Error + Send + Sync>;

/// What one turn said: the bot's answer to every arrival in its batch.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    /// Minted once per turn, so every waiter in a batch holds the same id.
    pub message_id: String,
    /// What the model finally said, as text. Empty when it chose to say nothing.
    /// Kept in step with [`Answer::parts`] (its [`parts_text`] projection) for
    /// the readers that speak only text; a platform that can attach files
    /// renders the parts themselves.
    pub text: String,
    /// What the model finally said, part by part: one text part for an answer
    /// built with [`Answer::new`], file and data parts included when a turn
    /// produced them ([`Answer::from_parts`]).
    pub parts: Vec<Part>,
}

impl Answer {
    /// An answer that is only words: `text` whole, as one text part.
    pub fn new(message_id: impl Into<String>, text: impl Into<String>) -> Self {
        let text = text.into();
        Self {
            message_id: message_id.into(),
            parts: vec![Part::text(text.clone())],
            text,
        }
    }

    /// An answer of parts, its `text` the parts' projection ([`parts_text`]).
    pub fn from_parts(message_id: impl Into<String>, parts: Vec<Part>) -> Self {
        Self {
            text: parts_text(&parts),
            parts,
            message_id: message_id.into(),
        }
    }
}

/// The whole answer a turn gives when it has nothing to say in reply:
/// being woken is not speaking, so a woken turn that should say nothing
/// answers with exactly this word and nothing else (the built-in prompt
/// says so), and a chat surface posts nothing for it.
pub const NO_REPLY: &str = "NO_REPLY";

/// Whether an answer text posts nothing on a chat surface: it is empty,
/// or it is exactly [`NO_REPLY`] once trimmed.
///
/// This is the one rule, asked at the places that already drop an empty
/// answer so `NO_REPLY` reuses that path rather than inventing one:
/// Discord's posting of a turn's answer, the terminal's print, a Delta
/// thread's append, a wake's settle in the clock (where silence is
/// `Outcome::Silent`, not a post), and progress said mid-turn. The
/// transcript and the trace are untouched — the drive saved the turn and
/// recorded its answer before any of these ask.
///
/// The A2A and OpenAI wires deliberately do not ask: their caller is
/// owed the turn's `Message` (docs/spec.md, decision 8), so they return
/// the answer text as it stands, `NO_REPLY` included. Normalizing the
/// text in the hub instead would have hidden it from those callers (and
/// not from a streamed turn, whose fragments have already left), which
/// is why suppression lives at the chat postings, not in [`Answer`].
pub fn says_nothing(text: &str) -> bool {
    let trimmed = text.trim();
    trimmed.is_empty() || trimmed == NO_REPLY
}

/// What a waiter is handed: the turn's answer, or why the turn failed.
///
/// The failure is a sentence and not the turn's error: it is shared by every waiter, and
/// what reaches a caller over a wire is the turn's business to word, not its internals.
pub type Reply = Result<Arc<Answer>, Arc<str>>;

/// Who is watching a turn's fragments: every waiter in its batch that asked to.
///
/// Empty for a turn nobody watches, which is how a turn knows to ask for a complete reply
/// rather than a stream. A watcher that hung up is skipped, never waited for: a slow or gone
/// client does not hold a turn.
#[derive(Debug, Default)]
pub struct Watchers(Vec<mpsc::UnboundedSender<Fragment>>);

impl Watchers {
    /// Nobody: the turn runs as it always did.
    pub fn none() -> Self {
        Self::default()
    }

    /// Whether anybody is watching.
    pub fn any(&self) -> bool {
        !self.0.is_empty()
    }

    /// Hand `fragment` to every watcher.
    pub fn emit(&self, fragment: Fragment) {
        if let Some((last, rest)) = self.0.split_last() {
            for watcher in rest {
                let _ = watcher.send(fragment.clone());
            }
            let _ = last.send(fragment);
        }
    }
}

/// Where a turn's progress is said, whole messages to a chat place.
///
/// A surface that renders a turn as chat messages (a Discord channel, a
/// terminal) cannot use a [`Watch`]: on a bus wire there is nobody local
/// to hand fragments to, and the gateway that carries the arrival is
/// owed only the answer. So a hub with a progress poster watches its
/// own chat turns internally — the same fragments, framed by
/// `crate::streaming` — and says each completed step at the turn's
/// context, which for those surfaces *is* the place (`discord:#123`,
/// `terminal:kaguya`). The final answer is untouched: the surface still
/// posts it, once, from the reply it was always owed.
///
/// Gating lives in [`ProgressPoster::wants`]: a place whose platform
/// takes no progress (the A2A/OpenAI endpoint, whose callers already
/// stream the turn; an internal context no platform owns) gets no
/// internal watcher at all, so its turns run exactly as they did —
/// unstreamed unless a real watcher asked. Posting is best-effort by
/// contract: [`ProgressPoster::progress`] drops what it cannot say and
/// never reports it as the turn's failure, and progress is drained off
/// the turn's own path, so a slow or refusing place delays nothing.
#[async_trait]
pub trait ProgressPoster: Send + Sync + 'static {
    /// Whether `place` — a turn's context, said as a place address — is
    /// said to with whole progress messages. Asked once per turn, before
    /// any watcher is attached for it.
    fn wants(&self, place: &str) -> bool;

    /// Say `text` at `place`, whole. What cannot be said is logged and
    /// dropped by the implementation, never handed back as an error.
    async fn progress(&self, place: &str, text: &str);
}

/// One watched arrival: the turn's fragments as they come, then its answer.
///
/// `fragments` ends when the turn does — its sender is dropped before `reply` is sent — so a
/// reader drains it and then awaits the answer. An arrival that is answered from the dedupe
/// gets no fragments at all, only the answer it was given before.
#[derive(Debug)]
pub struct Watch {
    /// The turn's fragments, in the order the model produced them.
    pub fragments: mpsc::UnboundedReceiver<Fragment>,
    /// The answer, as [`Hub::ask`] hands it.
    pub reply: oneshot::Receiver<Reply>,
}

/// What a context's task does with its arrivals: run one turn.
///
/// The return type is written out rather than left as `async fn` for one reason: the
/// future has to be `Send` so the hub can spawn it, and an `async fn` in a trait promises
/// nothing about auto traits. Implementations still write `async fn`; only the trait method
/// spells the bound.
pub trait Turns: Send + Sync + 'static {
    /// Run one turn for `context` with the arrivals that were waiting for it, and say what
    /// the bot answered.
    ///
    /// The batch is never empty. It is everything that queued while the previous turn ran,
    /// which is the unread delta a turn carries, not one turn per message. `watchers` are
    /// the waiters that asked to see the turn as it happens; a turn hands them its fragments
    /// and answers the same either way.
    ///
    /// An error ends nothing: it is logged, the context stays open, and the next arrival gets
    /// its own turn. A turn that cannot recover says so in what it returns rather than taking
    /// the channel down with it.
    ///
    /// `steer` holds what arrives while the turn runs; a turn that can read it mid-way takes
    /// it ([`Steer::take`]), and what it leaves is the next batch.
    fn turn(
        &self,
        context: &ContextId,
        arrivals: &[Message],
        watchers: &Watchers,
        steer: &Steer,
    ) -> impl Future<Output = Result<String, TurnError>> + Send;

    /// Whether `arrival`, coming in while a turn runs in `context`, should
    /// cancel that turn and lead the next one instead of joining it.
    ///
    /// The hub asks this for every arrival it offers to a running turn
    /// ([`Steer`]). A preempting arrival flags that turn's steer, so the turn
    /// stops at its next boundary and the arrival leads the next batch;
    /// what the stopped turn had already taken is handed back to it, not
    /// lost. The default never preempts: an arrival is read at the turn's
    /// next boundary and joins it.
    fn preempts(&self, _context: &ContextId, _arrival: &Message) -> bool {
        false
    }

    /// Compact `context`'s conversation now, between turns: summarize the span
    /// before the kept tail and record it, so the next turn reads summary +
    /// recent entries. The manual trigger beside the automatic one a turn
    /// applies before it starts.
    ///
    /// The default refuses: a `Turns` that cannot compact says so, and the
    /// caller reports the refusal rather than a compaction that never ran.
    fn compact(
        &self,
        context: &ContextId,
    ) -> impl Future<Output = Result<tsukuyomi_core::Compacted, CompactError>> + Send {
        let _ = context;
        std::future::ready(Err(CompactError::Failed(
            "this agent cannot compact conversations".to_string(),
        )))
    }

    /// Soft-compact `context` now: run the ephemeral soft pass over its
    /// projection and report the trim, with no model call and no summary —
    /// the manual twin of [`compact`](Turns::compact), for callers who want
    /// the old tool-result payloads trimmed without turning the page.
    /// Nothing is recorded: soft stays a derived projection. Refused while
    /// a turn is in flight, exactly as `compact` is.
    ///
    /// The default refuses, as `compact` does.
    fn compact_soft(
        &self,
        context: &ContextId,
    ) -> impl Future<Output = Result<tsukuyomi_core::SoftCompacted, CompactError>> + Send {
        let _ = context;
        std::future::ready(Err(CompactError::Failed(
            "this agent cannot soft-compact conversations".to_string(),
        )))
    }

    /// Cancel `context`: the turn in flight, when there is one, stops at its
    /// next boundary and settles rather than leaving its run for the next
    /// arrival to resume; with no turn running, a checkpointed run left
    /// waiting is cleared. Answers whether anything was cancelled. The
    /// default cancels nothing, for turns that cannot be stopped.
    fn cancel(&self, context: &ContextId) -> impl Future<Output = bool> + Send {
        let _ = context;
        std::future::ready(false)
    }

    /// The newest stored arrival id of each conversation whose key starts
    /// with `prefix`, as `(conversation, message_id)` pairs: where a
    /// platform that was down resumes from when it reconnects. The default
    /// knows none — a turns with no store behind it has no stored arrivals
    /// to resume from.
    fn newest_arrivals(&self, prefix: &str) -> impl Future<Output = Vec<(String, String)>> + Send {
        let _ = prefix;
        std::future::ready(Vec::new())
    }

    /// Record one arrival in the store before it is dispatched, answering
    /// the ingress key it stands under (`[conversation, message_id]`, or
    /// the ULID a no-id arrival was minted with) to settle it by, or `None`
    /// when nothing was recorded — a turns with no store behind it records
    /// nothing, and the caller settles nothing. This is the in-process half
    /// of the bus consumer's record-before-dispatch discipline, for the
    /// doors that ask the hub directly (see [`crate::wire`]): the row is
    /// what a reconnecting platform resumes from, so it must stand before
    /// the turn runs, not after.
    ///
    /// The default records nothing, for turns that cannot keep arrivals.
    fn record_arrival(
        &self,
        _context: &ContextId,
        _message: &Message,
    ) -> impl Future<Output = tsukuyomi_core::Result<Option<serde_json::Value>>> + Send {
        std::future::ready(Ok(None))
    }

    /// Settle the ingress row `key` stands for as `state` (`settled` after
    /// its turn answered, `failed` after any error), once the outcome of
    /// dispatching it is known. The default settles nothing, with the
    /// default `record_arrival` above.
    fn settle_arrival(
        &self,
        _key: &serde_json::Value,
        _state: &str,
    ) -> impl Future<Output = tsukuyomi_core::Result<()>> + Send {
        std::future::ready(Ok(()))
    }
}

/// A manual compaction that did not happen, and which kind of refusal it was:
/// a turn in flight (the caller may retry when it ends) or a failure (the
/// summarizer or the store said no, and the old context stands untouched).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompactError {
    /// A turn is in flight for the conversation, so compacting across it is refused.
    #[error("compaction refused: {0}")]
    Busy(String),
    /// The compaction was attempted and failed, or this agent cannot compact.
    #[error("compaction failed: {0}")]
    Failed(String),
}

/// The door into the contexts, as a wire sees it: hand an arrival over and be owed its answer.
///
/// [`Hub`] is the implementation; the trait exists so a wire holds `Arc<dyn Inbox>` and not a
/// `Hub<T>`, which keeps the turn's type out of every platform that carries a wire.
///
/// `cfg(test)` generates `MockInbox` beside the trait for this crate's own
/// unit tests (mockall must precede `#[async_trait]`). Integration suites
/// are separate crates and cannot see a `cfg(test)` mock, so they make
/// their double with `mockall::mock!` instead (see `tests/clock.rs`).
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait Inbox: Send + Sync + 'static {
    /// [`Hub::ask`].
    async fn ask(
        &self,
        context: ContextId,
        message: Message,
    ) -> Result<oneshot::Receiver<Reply>, Error>;

    /// [`Hub::watch`].
    async fn watch(&self, context: ContextId, message: Message) -> Result<Watch, Error>;

    /// [`Hub::follow`].
    async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error>;

    /// [`Hub::compact`]. The default refuses, for the doors that only ever
    /// carry arrivals and have no agent behind them worth asking.
    async fn compact(&self, context: ContextId) -> Result<tsukuyomi_core::Compacted, CompactError> {
        let _ = context;
        Err(CompactError::Failed(
            "this door cannot compact conversations".to_string(),
        ))
    }

    /// [`Hub::compact_soft`]. The default refuses, as `compact` does.
    async fn compact_soft(
        &self,
        context: ContextId,
    ) -> Result<tsukuyomi_core::SoftCompacted, CompactError> {
        let _ = context;
        Err(CompactError::Failed(
            "this door cannot soft-compact conversations".to_string(),
        ))
    }

    /// [`Hub::cancel`]. The default cancels nothing, for doors with no turn
    /// of their own to stop.
    async fn cancel(&self, context: ContextId) -> bool {
        let _ = context;
        false
    }

    /// [`Hub::flag_cancel`]. The default flags nothing.
    fn flag_cancel(&self, context: &ContextId) -> bool {
        let _ = context;
        false
    }

    /// [`Hub::newest_arrivals`]. The default knows none, for doors with no
    /// store behind them to resume from.
    async fn newest_arrivals(&self, _prefix: &str) -> Vec<(String, String)> {
        Vec::new()
    }

    /// [`Hub::record_arrival`]. The default records nothing (`Ok(None)`),
    /// for doors with no store behind them.
    async fn record_arrival(
        &self,
        _context: &ContextId,
        _message: &Message,
    ) -> tsukuyomi_core::Result<Option<serde_json::Value>> {
        Ok(None)
    }

    /// [`Hub::settle_arrival`]. The default settles nothing, with the
    /// default `record_arrival` above.
    async fn settle_arrival(
        &self,
        _key: &serde_json::Value,
        _state: &str,
    ) -> tsukuyomi_core::Result<()> {
        Ok(())
    }
}

#[async_trait]
impl<T: Turns> Inbox for Hub<T> {
    async fn ask(
        &self,
        context: ContextId,
        message: Message,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        Hub::ask(self, context, message).await
    }

    async fn watch(&self, context: ContextId, message: Message) -> Result<Watch, Error> {
        Hub::watch(self, context, message).await
    }

    async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        Hub::follow(self, context, message_id).await
    }

    async fn compact(&self, context: ContextId) -> Result<tsukuyomi_core::Compacted, CompactError> {
        Hub::compact(self, &context).await
    }

    async fn compact_soft(
        &self,
        context: ContextId,
    ) -> Result<tsukuyomi_core::SoftCompacted, CompactError> {
        Hub::compact_soft(self, &context).await
    }

    async fn cancel(&self, context: ContextId) -> bool {
        Hub::cancel(self, &context).await
    }

    fn flag_cancel(&self, context: &ContextId) -> bool {
        Hub::flag_cancel(self, context)
    }

    async fn newest_arrivals(&self, prefix: &str) -> Vec<(String, String)> {
        Hub::newest_arrivals(self, prefix).await
    }

    async fn record_arrival(
        &self,
        context: &ContextId,
        message: &Message,
    ) -> tsukuyomi_core::Result<Option<serde_json::Value>> {
        Hub::record_arrival(self, context, message).await
    }

    async fn settle_arrival(
        &self,
        key: &serde_json::Value,
        state: &str,
    ) -> tsukuyomi_core::Result<()> {
        Hub::settle_arrival(self, key, state).await
    }
}

/// The hub refusing an arrival.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The hub was shut down, so nothing handed to it would ever run.
    #[error("context `{context}` is closed: the hub was shut down")]
    Closed {
        /// Which context was refused.
        context: String,
    },
}

/// The contexts that are running, and the only way in.
pub struct Hub<T: Turns> {
    turns: Arc<T>,
    capacity: usize,
    debounce: Option<Debounce>,
    /// Where chat turns' progress is said, when a poster is wired in.
    progress: Option<Arc<dyn ProgressPoster>>,
    contexts: Mutex<HashMap<ContextId, Running>>,
    closed: AtomicBool,
}

/// Waiters following an id by the hand-over another door carries.
type Following = HashMap<String, Vec<oneshot::Sender<Reply>>>;

/// The last [`REMEMBERED`] answers of a context, by message id.
type Answered = VecDeque<(String, Arc<Answer>)>;

/// One context's task and the queue that feeds it.
struct Running {
    arrivals: mpsc::Sender<Pending>,
    task: JoinHandle<()>,
    /// Waiters following an id whose arrival another hand-over will carry
    /// (the bus consumer): registered here, resolved by the context task
    /// alongside the turn's own waiters. See [`Hub::follow`].
    followers: Arc<Mutex<Following>>,
    /// The last [`REMEMBERED`] answered ids, shared with `follow` so a
    /// repeat send of an already-answered id resolves at once instead of
    /// waiting for a hand-over that (on the bus path) a settled row will
    /// never make again.
    answered: Arc<Mutex<Answered>>,
    /// The steer of the turn running now, when one is: what [`Hub::cancel`]
    /// flags, so the running turn stops at its next boundary. `None`
    /// between turns, when there is nothing live to flag.
    steer: Arc<Mutex<Option<Arc<Steer>>>>,
}

/// An arrival in a context's queue, and whoever is waiting for its answer or watching its turn.
struct Pending {
    message: Message,
    reply: Option<oneshot::Sender<Reply>>,
    watcher: Option<mpsc::UnboundedSender<Fragment>>,
}

impl<T: Turns> Hub<T> {
    /// A hub that starts a context's task the first time an arrival names it.
    pub fn new(turns: T) -> Self {
        Self::with_capacity(turns, DEFAULT_CAPACITY)
    }

    /// The same, with room for `capacity` waiting arrivals per context.
    pub fn with_capacity(turns: T, capacity: usize) -> Self {
        Self {
            turns: Arc::new(turns),
            capacity: capacity.max(1),
            debounce: None,
            progress: None,
            contexts: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    /// The same hub, letting a batch nobody addressed wait as `debounce` says before its turn.
    pub fn with_debounce(mut self, debounce: Debounce) -> Self {
        self.debounce = Some(debounce);
        self
    }

    /// The same hub, saying each chat turn's progress — whole messages,
    /// one per completed model step — at the turn's place through
    /// `progress` (see [`ProgressPoster`]). Turns at places the poster
    /// does not want are unaffected, watcher or no watcher.
    pub fn with_progress(mut self, progress: Arc<dyn ProgressPoster>) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Compact `context`'s conversation between turns, through the same
    /// agent that runs its turns: the run store refuses while a turn is in
    /// flight, so this never folds a span a running turn is reading.
    pub async fn compact(
        &self,
        context: &ContextId,
    ) -> Result<tsukuyomi_core::Compacted, CompactError> {
        self.turns.compact(context).await
    }

    /// Soft-compact `context` between turns, through the same agent
    /// (see [`Turns::compact_soft`]). The run store refuses while a turn is
    /// in flight here too, so this never trims across a running turn.
    pub async fn compact_soft(
        &self,
        context: &ContextId,
    ) -> Result<tsukuyomi_core::SoftCompacted, CompactError> {
        self.turns.compact_soft(context).await
    }

    /// Cancel `context`'s turn: flag the running turn's steer, when one is
    /// running, so it stops at its next boundary; otherwise ask the turns
    /// to clear a run left checkpointed and waiting. Answers whether a
    /// live turn was flagged — when it was not, whatever was settled was
    /// settled by the turns themselves, and the caller settles its own
    /// record of the cancelled turn.
    pub async fn cancel(&self, context: &ContextId) -> bool {
        if self.flag_cancel(context) {
            tracing::event!(name: "cancel", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "intake", trace.conversation = context.as_str(), cancel.flagged_running = true, cancel.cleared_waiting = false);
            return true;
        }
        let cleared = self.turns.cancel(context).await;
        tracing::event!(name: "cancel", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "intake", trace.conversation = context.as_str(), cancel.flagged_running = false, cancel.cleared_waiting = cleared);
        cleared
    }

    /// Flag `context`'s running turn to stop at its next boundary, without
    /// awaiting anything: the synchronous half of [`Hub::cancel`], for a
    /// caller that learns the turn is unwanted from a drop — a client's
    /// dropped response — and must flag it before anything else can claim
    /// the conversation and be flagged in its place. Answers whether a
    /// live turn was flagged; clearing a checkpointed run left waiting
    /// stays [`Hub::cancel`]'s async half.
    pub fn flag_cancel(&self, context: &ContextId) -> bool {
        let steer = {
            let contexts = self.contexts();
            contexts.get(context).and_then(|running| {
                running
                    .steer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
            })
        };
        match steer {
            Some(steer) => {
                steer.cancel();
                true
            }
            None => false,
        }
    }

    /// The newest stored arrival id of each conversation whose key starts
    /// with `prefix`, through the turns behind this hub: where a reconnecting
    /// platform resumes from. Empty when the turns keep no store.
    pub async fn newest_arrivals(&self, prefix: &str) -> Vec<(String, String)> {
        self.turns.newest_arrivals(prefix).await
    }

    /// Record one arrival before it is dispatched, through the turns behind
    /// this hub, answering the ingress key to settle it by. `None` when the
    /// turns keep no store. See [`Turns::record_arrival`].
    pub async fn record_arrival(
        &self,
        context: &ContextId,
        message: &Message,
    ) -> tsukuyomi_core::Result<Option<serde_json::Value>> {
        self.turns.record_arrival(context, message).await
    }

    /// Settle the ingress row `key` stands for as `state`, through the turns
    /// behind this hub. See [`Turns::settle_arrival`].
    pub async fn settle_arrival(
        &self,
        key: &serde_json::Value,
        state: &str,
    ) -> tsukuyomi_core::Result<()> {
        self.turns.settle_arrival(key, state).await
    }

    /// How many contexts have a task now.
    pub fn running(&self) -> usize {
        self.contexts().len()
    }

    /// Hand one arrival to its context, starting that context's task if this is the first.
    ///
    /// Nobody waits for the answer: what the turn says is the turn's to deliver. Awaits room
    /// in the context's queue. That backpressure is the messenger's, and it is per context: a
    /// chat that is behind slows the connection that feeds it and nothing else. Answers
    /// [`Error::Closed`] once [`Hub::shutdown`] has been called.
    pub async fn deliver(
        &self,
        context: impl Into<ContextId>,
        message: Message,
    ) -> Result<(), Error> {
        self.enqueue(
            context.into(),
            Pending {
                message,
                reply: None,
                watcher: None,
            },
        )
        .await
    }

    /// Hand one arrival to its context and be owed the answer.
    ///
    /// The returned slot resolves when the turn that consumed the arrival ends. A slot whose
    /// sender is dropped without a reply means the context's task ended under it — a turn
    /// panicked — and is the caller's to report.
    pub async fn ask(
        &self,
        context: impl Into<ContextId>,
        message: Message,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        let (reply, answer) = oneshot::channel();
        self.enqueue(
            context.into(),
            Pending {
                message,
                reply: Some(reply),
                watcher: None,
            },
        )
        .await?;
        Ok(answer)
    }

    /// Follow `message_id` in `context` without handing anything over: the
    /// slot resolves with the answer of the turn that carries that id,
    /// however it was handed over (on a bus wire the consumer is the
    /// hand-over — see [`crate::ingress`]). Registered before that
    /// hand-over arrives, it is resolved beside the turn's own waiters.
    ///
    /// The wire follows, then publishes — registration before the arrival
    /// exists is the guarantee: the context task resolves registered
    /// followers beside the turn that carries their id (in-batch, from
    /// the answered cache, or on steer), so a follow-first waiter can
    /// never miss its turn. A repeat follow of an already-answered id
    /// resolves at once from the shared answered cache (the task keeps
    /// it in step), so neither order can hang.
    pub async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        // One path for both branches (task running or just started):
        // cache-check and registration under the followers lock, in that
        // order, so serve's publish+drain (same lock) can never slip
        // between them and strand this waiter.
        let (reply, answer) = oneshot::channel();
        let running = {
            let contexts = self.contexts();
            contexts.get(&context).map(|running| {
                (
                    Arc::clone(&running.followers),
                    Arc::clone(&running.answered),
                )
            })
        };
        let (followers, answered) = match running {
            Some(pair) => pair,
            None => {
                if self.closed.load(Ordering::Acquire) {
                    return Err(Error::Closed {
                        context: context.to_string(),
                    });
                }
                // No task yet: start one (it idles until the consumer's
                // hand-over), then take its maps.
                let _ = self.sender(&context)?;
                let contexts = self.contexts();
                let Some(running) = contexts.get(&context) else {
                    return Err(Error::Closed {
                        context: context.to_string(),
                    });
                };
                (
                    Arc::clone(&running.followers),
                    Arc::clone(&running.answered),
                )
            }
        };
        // The one lock order, followers then answered, held by both
        // follow (here) and serve's publish+drain: cache-check and
        // registration are atomic against publish and drain, so no
        // interleaving strands a waiter.
        let mut waiting = followers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cached = answered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .rev()
            .find(|(seen, _)| seen == message_id)
            .map(|(_, answer)| Arc::clone(answer));
        if let Some(cached_answer) = cached {
            let _ = reply.send(Ok(Arc::clone(&cached_answer)));
            return Ok(answer);
        }
        waiting
            .entry(message_id.to_string())
            .or_default()
            .push(reply);
        Ok(answer)
    }
    /// [`Hub::ask`], and watch the turn as it happens.
    ///
    /// The turn that consumes the arrival streams its model calls and hands every fragment
    /// over as it is produced; it settles and answers exactly as an asked turn does. If the
    /// batch has other waiters, they get the same answer, and a turn with one watcher streams
    /// for everyone who asked to watch it.
    pub async fn watch(
        &self,
        context: impl Into<ContextId>,
        message: Message,
    ) -> Result<Watch, Error> {
        let (reply, answer) = oneshot::channel();
        let (watcher, fragments) = mpsc::unbounded_channel();
        self.enqueue(
            context.into(),
            Pending {
                message,
                reply: Some(reply),
                watcher: Some(watcher),
            },
        )
        .await?;
        Ok(Watch {
            fragments,
            reply: answer,
        })
    }

    /// Put `pending` in its context's queue.
    async fn enqueue(&self, context: ContextId, pending: Pending) -> Result<(), Error> {
        let mut pending = pending;
        for attempt in 0..2 {
            let arrivals = self.sender(&context)?;
            match arrivals.send(pending).await {
                Ok(()) => return Ok(()),
                // The task is gone: a turn panicked, or a shutdown raced this call. Forget
                // the stale entry and try once more, which either starts a fresh task or
                // finds the hub closed.
                Err(error) => {
                    pending = error.0;
                    self.forget(&context, &arrivals);
                    if attempt == 1 {
                        break;
                    }
                }
            }
        }
        Err(Error::Closed {
            context: context.to_string(),
        })
    }

    /// Close every context: drop its queue, let the turns already running finish, and wait.
    ///
    /// Arrivals already queued still run before their task ends. A turn that never returns
    /// holds this call forever, so a caller with a deadline wraps it in a timeout.
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let running: Vec<Running> = {
            let mut contexts = self.contexts();
            contexts.drain().map(|(_, running)| running).collect()
        };
        for Running { arrivals, task, .. } in running {
            drop(arrivals);
            if task.await.is_err() {
                tracing::warn!("a context's task did not end cleanly");
            }
        }
    }

    /// The context's queue, starting its task if it has none.
    fn sender(&self, context: &ContextId) -> Result<mpsc::Sender<Pending>, Error> {
        let mut contexts = self.contexts();
        if let Some(running) = contexts.get(context) {
            return Ok(running.arrivals.clone());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed {
                context: context.to_string(),
            });
        }
        let (arrivals, queue) = mpsc::channel(self.capacity);
        let followers = Arc::new(Mutex::new(HashMap::new()));
        let answered = Arc::new(Mutex::new(VecDeque::new()));
        let steer_slot = Arc::new(Mutex::new(None));
        let task = tokio::spawn(serve(
            self.turns.clone(),
            context.clone(),
            queue,
            self.debounce,
            self.progress.clone(),
            Arc::clone(&followers),
            Arc::clone(&answered),
            Arc::clone(&steer_slot),
        ));
        contexts.insert(
            context.clone(),
            Running {
                arrivals: arrivals.clone(),
                task,
                followers,
                answered,
                steer: steer_slot,
            },
        );
        Ok(arrivals)
    }

    /// Drop the entry for `context` if it is still the one that fed `stale`.
    fn forget(&self, context: &ContextId, stale: &mpsc::Sender<Pending>) {
        let mut contexts = self.contexts();
        if contexts
            .get(context)
            .is_some_and(|running| running.arrivals.same_channel(stale))
        {
            contexts.remove(context);
        }
    }

    /// The table, even if a turn panicked while holding it: nothing here half-writes it.
    fn contexts(&self) -> MutexGuard<'_, HashMap<ContextId, Running>> {
        self.contexts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// How long a context waits for people to stop before it hands a batch over, the waker's wait.
///
/// A batch with nothing addressed to the bot waits until `quiet` has passed with no new
/// message, and never longer than `most` after its first. An addressed arrival ends the wait
/// at once: a mention or a DM is answered now, with whatever came before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Debounce {
    /// The quiet after the last arrival that ends the wait.
    pub quiet: Duration,
    /// The longest a batch waits after its first arrival.
    pub most: Duration,
}

impl Debounce {
    /// The shape of a chat burst: three seconds of quiet ends it, and twenty seconds after
    /// its first message caps it, so a room that never stops talking is still answered.
    pub const CHAT: Self = Self {
        quiet: Duration::from_secs(3),
        most: Duration::from_secs(20),
    };
}

/// What arrived in a context while its turn ran, for that turn to take.
///
/// A turn takes it when it can read it — between two model calls, with a tool batch's
/// results — and those arrivals are then part of the turn: their waiters get its answer. What
/// the turn did not take is the next batch, as before. An arrival somebody is watching waits
/// for a turn of its own, whose fragments it can see from the start.
#[derive(Default)]
pub struct Steer(Mutex<Steering>);

#[derive(Default)]
struct Steering {
    waiting: Vec<Pending>,
    taken: Vec<Pending>,
    /// The turn was cancelled from outside: the running turn reads it at
    /// its next boundary and settles rather than driving on.
    cancelled: AtomicBool,
}

impl Steer {
    /// Nothing to take: for a turn run outside a hub.
    pub fn none() -> Self {
        Self::default()
    }

    /// The arrivals waiting now, which join the running turn.
    pub fn take(&self) -> Vec<Message> {
        let mut steering = self.lock();
        // A cancelled turn is on its way out: nothing it took would be saved,
        // so what waited must stay waiting for the next turn.
        if steering.cancelled.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let (taken, watched): (Vec<Pending>, Vec<Pending>) = std::mem::take(&mut steering.waiting)
            .into_iter()
            .partition(|pending| pending.watcher.is_none());
        steering.waiting = watched;
        let arrivals = taken
            .iter()
            .map(|pending| pending.message.clone())
            .collect();
        steering.taken.extend(taken);
        arrivals
    }

    /// Cancel the turn reading this steer, when it reads it next.
    pub fn cancel(&self) {
        self.lock().cancelled.store(true, Ordering::SeqCst);
    }

    /// Whether the turn reading this steer was cancelled from outside.
    pub fn is_cancelled(&self) -> bool {
        self.lock().cancelled.load(Ordering::SeqCst)
    }

    fn push(&self, pending: Pending) {
        self.lock().waiting.push(pending);
    }

    fn into_parts(&self) -> (Vec<Pending>, Vec<Pending>) {
        let mut steering = self.lock();
        (
            std::mem::take(&mut steering.taken),
            std::mem::take(&mut steering.waiting),
        )
    }

    fn lock(&self) -> MutexGuard<'_, Steering> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// One context's task: take arrivals in order, run one turn at a time, answer the waiters.
/// Say one watched turn's progress at its place, whole message by whole
/// message: fragments framed the one way (`crate::streaming`), coalesced
/// one step at a time (`crate::streaming::Progress`), posted in the order
/// the steps completed. Ends when the turn's fragments end — its senders
/// drop before the answer is sent — flushing a step that ended in tool
/// calls, and nothing else: the finishing step is the answer, which the
/// place's own surface posts from the reply. A post that cannot be made
/// is the poster's to log and drop; this drain only ever awaits it off
/// the turn's path.
/// One arrival as an `arrival` span under its batch's intake span:
/// who and what it was (its text whole, like every content attribute),
/// whether it was addressed to the bot or overheard, and how the
/// batch took it. The caller drops the span at once — it is a
/// finished occurrence, recorded whole before the drop.
fn arrival_span(
    parent: &tracing::Span,
    message: &Message,
    via: &str,
    outcome: &str,
) -> tracing::Span {
    let span = tracing::debug_span!(target: crate::tracing::TRACE_TARGET, parent: parent, "arrival",
        arrival.message_id = tracing::field::Empty, arrival.person = tracing::field::Empty, arrival.role = tracing::field::Empty,
        arrival.addressed = tracing::field::Empty, arrival.parts = tracing::field::Empty, arrival.via = tracing::field::Empty,
        arrival.outcome = tracing::field::Empty, arrival.text = tracing::field::Empty);
    if let Some(id) = &message.message_id {
        span.record("arrival.message_id", id.as_str());
    }
    if let Some(person) = message.person() {
        span.record("arrival.person", person);
    }
    span.record(
        "arrival.role",
        match message.role {
            Role::User => "user",
            Role::Agent => "agent",
        },
    );
    span.record("arrival.addressed", message.addressed());
    span.record("arrival.parts", message.parts.len() as i64);
    span.record("arrival.via", via);
    span.record("arrival.outcome", outcome);
    span.record("arrival.text", &message.text());
    span
}

async fn drain_progress(
    mut fragments: mpsc::UnboundedReceiver<Fragment>,
    poster: Arc<dyn ProgressPoster>,
    place: String,
) {
    let mut framer = crate::streaming::Framer::new();
    let mut progress = crate::streaming::Progress::new();
    while let Some(fragment) = fragments.recv().await {
        if let Some(event) = framer.frame(fragment)
            && let Some(text) = progress.event(&event)
        {
            poster.progress(&place, &text).await;
        }
    }
    if let Some(text) = progress.finish() {
        poster.progress(&place, &text).await;
    }
}

async fn serve<T: Turns>(
    turns: Arc<T>,
    context: ContextId,
    mut queue: mpsc::Receiver<Pending>,
    debounce: Option<Debounce>,
    progress: Option<Arc<dyn ProgressPoster>>,
    followers: Arc<Mutex<Following>>,
    answered_cache: Arc<Mutex<Answered>>,
    steer_slot: Arc<Mutex<Option<Arc<Steer>>>>,
) {
    // The answered cache is shared with `Hub::follow` (see Running):
    // follow checks it at registration, this task maintains it.
    let mut answered: VecDeque<(String, Arc<Answer>)> = VecDeque::new();
    // What arrived during the last turn and was not taken by it: the next batch's start.
    let mut carried: Vec<Pending> = Vec::new();
    // A cancelled turn's waiters and streams: the turn that answers the batch
    // it was handed answers them too, so they wait for that one.
    let mut held_waiters: Vec<oneshot::Sender<Reply>> = Vec::new();
    let mut held_watchers = Watchers::none();
    let mut open = true;
    loop {
        let mut batch = std::mem::take(&mut carried);
        if batch.is_empty() {
            match queue.recv().await {
                Some(first) => batch.push(first),
                None => break,
            }
        }
        while let Ok(next) = queue.try_recv() {
            batch.push(next);
        }
        // The batch's intake episode opens before the debounce wait, so
        // the wait is inside it: arrivals, the batch span (immediate or
        // debounced, and how long it waited), then steer and settle.
        let debounced = debounce.is_some() && !batch.iter().any(|p| p.message.addressed());
        let intake_started = tokio::time::Instant::now();
        let intake_span = tracing::debug_span!(
            target: crate::tracing::TRACE_TARGET,
            "intake",
            trace.episode = true,
            trace.conversation = context.as_str(),
            intake.pending = batch.len() as i64,
            intake.outcome = tracing::field::Empty,
            intake.ms = tracing::field::Empty,
            error = tracing::field::Empty
        );
        if let Some(debounce) = debounce {
            let started = tokio::time::Instant::now();
            let latest = started + debounce.most;
            while open && !batch.iter().any(|pending| pending.message.addressed()) {
                let until = (tokio::time::Instant::now() + debounce.quiet).min(latest);
                match tokio::time::timeout_at(until, queue.recv()).await {
                    Ok(Some(next)) => batch.push(next),
                    Ok(None) => open = false,
                    Err(_) => break,
                }
            }
        }

        let pending_count = batch.len();
        let mut arrivals = Vec::with_capacity(batch.len());
        let mut waiters = Vec::new();
        let mut watchers = Watchers::none();
        // A cancelled batch's streams follow its answer into the next turn.
        watchers.0.extend(std::mem::take(&mut held_watchers.0));
        let mut ids: Vec<String> = Vec::new();
        for Pending {
            message,
            reply,
            watcher,
        } in batch
        {
            // The arrival as received, before dedupe takes it: the same
            // checks the branches below make, named as the span's outcome.
            let outcome = match message.message_id.as_deref() {
                Some(id) if answered.iter().any(|(seen, _)| seen == id) => "already_answered",
                Some(id) if ids.iter().any(|seen| seen == id) => "duplicate",
                _ => "accepted",
            };
            drop(arrival_span(&intake_span, &message, "queue", outcome));
            if let Some(id) = message.message_id.as_deref() {
                // Already answered: the same answer again, and no turn — so nothing to watch,
                // and the watcher's stream ends empty when it is dropped here.
                if let Some((_, answer)) = answered.iter().find(|(seen, _)| seen == id) {
                    if let Some(reply) = reply {
                        let _ = reply.send(Ok(Arc::clone(answer)));
                    }
                    {
                        let mut waiting = followers
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if let Some(slots) = waiting.remove(id) {
                            drop(waiting);
                            for slot in slots {
                                let _ = slot.send(Ok(Arc::clone(answer)));
                            }
                        }
                    }
                    continue;
                }
                // Already in this batch: one more waiter on the same turn.
                if ids.iter().any(|seen| seen == id) {
                    waiters.extend(reply);
                    watchers.0.extend(watcher);
                    continue;
                }
                ids.push(id.to_string());
            }
            waiters.extend(reply);
            watchers.0.extend(watcher);
            arrivals.push(message);
        }
        {
            // Followers of ids in this batch: the wire that published and
            // waits on the consumer's hand-over joins this turn.
            let mut waiting = followers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for id in &ids {
                if let Some(slots) = waiting.remove(id) {
                    waiters.extend(slots);
                }
            }
        }
        {
            let batch_span = tracing::debug_span!(target: crate::tracing::TRACE_TARGET, parent: &intake_span, "batch",
                batch.events = tracing::field::Empty, batch.pending = tracing::field::Empty, batch.addressed = tracing::field::Empty,
                batch.waiters = tracing::field::Empty, batch.mode = tracing::field::Empty, batch.debounce_ms = tracing::field::Empty);
            batch_span.record("batch.events", arrivals.len() as i64);
            batch_span.record("batch.pending", pending_count as i64);
            batch_span.record(
                "batch.addressed",
                arrivals.iter().filter(|a| a.addressed()).count() as i64,
            );
            batch_span.record("batch.waiters", waiters.len() as i64);
            if debounced {
                batch_span.record("batch.mode", "debounce");
                batch_span.record(
                    "batch.debounce_ms",
                    intake_started.elapsed().as_millis() as i64,
                );
            } else {
                batch_span.record("batch.mode", "immediate");
            }
            drop(batch_span);
        }
        if arrivals.is_empty() {
            intake_span.record("intake.outcome", "no_turn");
            drop(intake_span);
            if open {
                continue;
            }
            break;
        }

        // A chat place with a poster gets an internal watcher of its own:
        // the turn streams (as it would for any watcher), and the drain
        // below says each completed step there as it completes. Detached
        // and sequential in fragment order, so a slow place never delays
        // the turn or its answer, and progress keeps its order. Places
        // the poster does not want — a streaming endpoint's contexts, an
        // internal one — attach nothing and run unstreamed, as before.
        // Where the client's streams end and the poster's begins: its drain
        // belongs to this turn, and carrying it would say the next turn's
        // steps a second time.
        let streamed = watchers.0.len();
        if let Some(poster) = &progress
            && poster.wants(context.as_str())
        {
            let (sender, fragments) = mpsc::unbounded_channel();
            watchers.0.push(sender);
            tokio::spawn(drain_progress(
                fragments,
                Arc::clone(poster),
                context.to_string(),
            ));
        }

        // While the turn runs, what arrives is offered to it rather than left in the queue.
        // The slot names this turn's steer for `Hub::cancel` while it runs,
        // and is cleared the moment it settles, so a cancel between turns
        // never flags a steer nobody is reading.
        let steer = Arc::new(Steer::default());
        {
            let mut slot = steer_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = Some(Arc::clone(&steer));
        }
        let turn = {
            let running = turns.turn(&context, &arrivals, &watchers, &steer);
            tokio::pin!(running);
            loop {
                tokio::select! {
                    turn = &mut running => break turn,
                    next = queue.recv(), if open => match next {
                        Some(next) => {
                            // A person speaking to the bot supersedes the
                            // answer in flight (see `Turns::preempts`): the
                            // turn is flagged to stop at its boundary, and
                            // this arrival leads the next one.
                            if turns.preempts(&context, &next.message) {
                                tracing::debug!(
                                    context = %context,
                                    message = %next.message.message_id.as_deref().unwrap_or_default(),
                                    "an arrival preempted the running turn"
                                );
                                steer.cancel();
                            }
                            steer.push(next);
                        }
                        None => open = false,
                    },
                }
            }
        };
        {
            let mut slot = steer_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = None;
        }
        // The fragments end before the answer is sent, so a watcher that drains them and then
        // awaits its reply never waits on a stream nobody will close.
        let (taken, left) = steer.into_parts();
        // A turn stopped from outside (a preempting message, /stop, a dropped
        // response) abandons its partial work, and nothing it was handed was
        // saved: the batch it was answering, what it took and what waited all
        // lead the next batch, in arrival order, and the waiters and streams
        // of both stay pending on that turn's answer instead of failing with
        // this one.
        let cancelled = turn.is_err() && steer.is_cancelled();
        if cancelled && open {
            let mut back: Vec<Pending> = arrivals
                .into_iter()
                .map(|message| Pending {
                    message,
                    reply: None,
                    watcher: None,
                })
                .collect();
            back.extend(taken);
            back.extend(left);
            carried = back;
            held_waiters.extend(waiters);
            let mut streams = std::mem::take(&mut watchers.0);
            streams.truncate(streamed);
            held_watchers.0.extend(streams);
            intake_span.record("intake.outcome", "cancelled");
            intake_span.record("intake.ms", intake_started.elapsed().as_millis() as i64);
            drop(intake_span);
            continue;
        }
        let (taken, next_batch) = if cancelled {
            let mut back = taken;
            back.extend(left);
            (Vec::new(), back)
        } else {
            (taken, left)
        };
        drop(watchers);
        carried = next_batch;
        // What arrived while the turn ran and joined it: its arrivals
        // (recorded now, as the turn took them) and the one steer span
        // naming the injection.
        if !taken.is_empty() {
            for pending in &taken {
                drop(arrival_span(
                    &intake_span,
                    &pending.message,
                    "steer",
                    "accepted",
                ));
            }
            let steer_span = tracing::debug_span!(target: crate::tracing::TRACE_TARGET, parent: &intake_span, "steer",
                steer.events = tracing::field::Empty, steer.addressed = tracing::field::Empty);
            steer_span.record("steer.events", taken.len() as i64);
            steer_span.record(
                "steer.addressed",
                taken.iter().filter(|p| p.message.addressed()).count() as i64,
            );
            drop(steer_span);
        }
        for Pending { message, reply, .. } in taken {
            if let Some(id) = &message.message_id {
                let mut waiting = followers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(slots) = waiting.remove(id) {
                    waiters.extend(slots);
                }
            }
            waiters.extend(reply);
            ids.extend(message.message_id);
        }
        let reply: Reply = match turn {
            Ok(text) => Ok(Arc::new(Answer::new(crate::id().to_string(), text))),
            Err(error) => {
                // An intentional cancel (a dropped response, a cancel
                // route, a preempting message) is not a failure: the
                // driver settled the run exactly as asked. Typed, not
                // text-matched: rig's Cancelled variant inside core's
                // Rig refusal. A preempting cancel additionally leaves
                // the arrivals it took waiting for the next turn (handled
                // above via `cancelled`).
                let rig_cancelled = error
                    .downcast_ref::<tsukuyomi_core::Error>()
                    .is_some_and(|e| {
                        matches!(e, tsukuyomi_core::Error::Rig(rig) if matches!(**rig, rig_agent::run::PromptError::Cancelled { .. }))
                    });
                if cancelled || rig_cancelled {
                    if cancelled {
                        tracing::debug!(
                            context = %context,
                            error = %error,
                            "a turn was cancelled; the arrivals it took wait for the next"
                        );
                    } else {
                        tracing::warn!(
                            context = %context,
                            arrivals = arrivals.len(),
                            error = %error,
                            "a turn was cancelled; the context stays open"
                        );
                    }
                } else {
                    tracing::error!(
                        context = %context,
                        arrivals = arrivals.len(),
                        error = %error,
                        "a turn failed; the context stays open"
                    );
                }
                Err(Arc::from("the turn failed; the context is still open"))
            }
        };
        for waiter in held_waiters.drain(..).chain(waiters) {
            // A waiter that hung up is not a failure: the answer is still the turn's.
            let _ = waiter.send(reply.clone());
        }
        if let Ok(answer) = &reply {
            for id in &ids {
                answered.push_back((id.clone(), Arc::clone(answer)));
                if answered.len() > REMEMBERED {
                    answered.pop_front();
                }
            }
            // Publish + drain under the followers lock (order: followers,
            // then answered — the same order `follow` registers in), so a
            // follow can never check a stale cache, register, and miss
            // this drain: it either registers before the drain (resolved
            // here) or after the publish (sees the cache and resolves at
            // once).
            {
                let mut waiting = followers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Ok(mut shared) = answered_cache
                    .lock()
                    .map_err(|poisoned| poisoned.into_inner())
                {
                    *shared = answered.clone();
                }
                let mut drained: Vec<oneshot::Sender<Reply>> = Vec::new();
                for id in &ids {
                    if let Some(slots) = waiting.remove(id) {
                        drained.extend(slots);
                    }
                }
                // Also resolve any follower of an id this turn answered
                // that arrived via steer (already drained above beside
                // the waiters) — the cache publish covers the rest.
                drop(waiting);
                for slot in drained {
                    let _ = slot.send(reply.clone());
                }
            }
        }
        {
            let outcome = match &reply {
                Ok(_) => "answered",
                Err(_) => "failed",
            };
            intake_span.record("intake.outcome", outcome);
            intake_span.record("intake.ms", intake_started.elapsed().as_millis() as i64);
            if matches!(reply, Err(_)) {
                intake_span.record("error", "the turn failed; the context is still open");
            }
            drop(intake_span);
        }
        if !open && carried.is_empty() {
            break;
        }
    }
    // A context that ended with a cancelled batch still waiting has no next
    // turn to answer it with: say so rather than dropping the waiter silently.
    for waiter in held_waiters.drain(..) {
        let _ = waiter.send(Err(Arc::from("the turn failed; the context is still open")));
    }
    tracing::debug!(context = %context, "a context's task ended");
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    use super::*;

    #[test]
    fn only_an_answer_that_is_exactly_no_reply_says_nothing() {
        // The convention the prompt teaches: the word alone, trimmed, is
        // silence on a chat surface; anything wearing it as text is speech
        // and posts verbatim.
        assert!(says_nothing(NO_REPLY));
        assert!(says_nothing("  NO_REPLY\n"));
        assert!(says_nothing(""), "an empty answer already said nothing");
        assert!(!says_nothing("NO_REPLY."), "punctuation makes it a reply");
        assert!(!says_nothing("NO_REPLY, thanks"));
        assert!(!says_nothing("thanks\nNO_REPLY"));
        assert!(!says_nothing("no_reply"), "the word is exact, case and all");
        assert!(!says_nothing("the deploy is done"));
    }

    /// The extension fallback names only the image kinds it lists, whatever
    /// the filename's case or company.
    #[test]
    fn an_extension_names_an_image_type() {
        assert_eq!(extension_mime_type("x.png"), Some("image/png"));
        assert_eq!(extension_mime_type("x.JPG"), Some("image/jpeg"));
        assert_eq!(extension_mime_type("x.jpeg"), Some("image/jpeg"));
        assert_eq!(extension_mime_type("x.gif"), Some("image/gif"));
        assert_eq!(extension_mime_type("x.webp"), Some("image/webp"));
        assert_eq!(extension_mime_type("x.avif"), Some("image/avif"));
        assert_eq!(extension_mime_type("x.png.bak"), None);
        assert_eq!(extension_mime_type("noext"), None);
        assert_eq!(extension_mime_type("x."), None);
    }

    /// What a test turn did, in order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Saw {
        Turn { context: String, texts: Vec<String> },
        Failed(String),
        Done(String),
    }

    /// A [`Turns`] that records, can hold a context's turns open, can take
    /// what steered into them, can be preempted, and can fail the first few.
    struct Scripted {
        saw: mpsc::UnboundedSender<Saw>,
        gate: Option<(String, Arc<Semaphore>)>,
        after: Option<(String, Arc<Semaphore>)>,
        preempting: Option<String>,
        takes: bool,
        failures: AtomicUsize,
    }

    impl Scripted {
        fn new(saw: mpsc::UnboundedSender<Saw>) -> Self {
            Self {
                saw,
                gate: None,
                after: None,
                preempting: None,
                takes: false,
                failures: AtomicUsize::new(0),
            }
        }

        /// Turns in this context wait for a permit on `gate` before they finish.
        fn gated(mut self, context: &str, gate: Arc<Semaphore>) -> Self {
            self.gate = Some((context.to_string(), gate));
            self
        }

        /// Arrivals in this context preempt the turn running there.
        fn preempting(mut self, context: &str) -> Self {
            self.preempting = Some(context.to_string());
            self
        }

        /// Turns read their steer, as a turn between two model calls does.
        fn taking(mut self) -> Self {
            self.takes = true;
            self
        }

        /// Turns in this context wait for a permit on `gate` again after taking.
        fn held_after(mut self, context: &str, gate: Arc<Semaphore>) -> Self {
            self.after = Some((context.to_string(), gate));
            self
        }

        /// The first `count` turns fail, and the rest succeed.
        fn failing(self, count: usize) -> Self {
            self.failures.store(count, Ordering::Relaxed);
            self
        }
    }

    impl Turns for Scripted {
        fn preempts(&self, context: &ContextId, _arrival: &Message) -> bool {
            self.preempting.as_deref() == Some(context.as_str())
        }

        async fn turn(
            &self,
            context: &ContextId,
            arrivals: &[Message],
            watchers: &Watchers,
            steer: &Steer,
        ) -> Result<String, TurnError> {
            let mut texts: Vec<String> = arrivals.iter().map(|it| it.text()).collect();
            let _ = self.saw.send(Saw::Turn {
                context: context.to_string(),
                texts: texts.clone(),
            });
            if let Some((gated, gate)) = &self.gate
                && gated == context.as_str()
            {
                gate.acquire()
                    .await
                    .expect("the gate is never closed")
                    .forget();
            }
            if self.takes {
                texts.extend(steer.take().into_iter().map(|it| it.text()));
            }
            if let Some((held, gate)) = &self.after
                && held == context.as_str()
            {
                gate.acquire()
                    .await
                    .expect("the gate is never closed")
                    .forget();
            }
            // A cancelled turn stops at this boundary, as a driven run does.
            if steer.is_cancelled() {
                let _ = self.saw.send(Saw::Failed(context.to_string()));
                return Err("the turn was cancelled".into());
            }
            let answer = format!("{context} heard {}", texts.join(" + "));
            // Watched, the answer leaves in two fragments before the turn returns it.
            if watchers.any() {
                let (head, tail) = answer.split_at(answer.len() / 2);
                for piece in [head, tail] {
                    watchers.emit(Fragment {
                        call: 1,
                        delta: Delta::Text(piece.to_string()),
                    });
                }
            }
            let failed = self
                .failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if failed {
                let _ = self.saw.send(Saw::Failed(context.to_string()));
                return Err("a scripted failure".into());
            }
            let _ = self.saw.send(Saw::Done(context.to_string()));
            Ok(answer)
        }
    }

    /// The next thing a turn did, or a failure that names the turn that never came.
    async fn next(saw: &mut mpsc::UnboundedReceiver<Saw>) -> Saw {
        timeout(Duration::from_secs(5), saw.recv())
            .await
            .expect("a turn should have happened")
            .expect("the hub should still be open")
    }

    #[tokio::test]
    async fn a_blocked_context_does_not_hold_up_another() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("slow", gate.clone()));

        hub.deliver("slow", Message::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "slow".into(),
                texts: vec!["one".into()],
            }
        );

        // The other context answers while the first is still inside its turn.
        hub.deliver("fast", Message::say("two"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "fast".into(),
                texts: vec!["two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("fast".into()));

        gate.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Done("slow".into()));
        assert_eq!(hub.running(), 2);

        hub.shutdown().await;
        assert_eq!(hub.running(), 0);
        assert!(hub.deliver("slow", Message::say("three")).await.is_err());
    }

    #[tokio::test]
    async fn overheard_arrivals_wait_for_quiet_and_a_mention_ends_the_wait() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes)).with_debounce(Debounce {
            quiet: Duration::from_millis(200),
            most: Duration::from_secs(4),
        });
        hub.deliver("room", Message::say("one").overheard())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        hub.deliver("room", Message::say("two").overheard())
            .await
            .unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "room".into(),
                texts: vec!["one".into(), "two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("room".into()));

        // A mention does not wait out the quiet: it goes now, with what came before it.
        let long = Hub::new(Scripted::new({
            let (notes, rest) = mpsc::unbounded_channel();
            saw = rest;
            notes
        }))
        .with_debounce(Debounce {
            quiet: Duration::from_secs(30),
            most: Duration::from_secs(60),
        });
        long.deliver("room", Message::say("chatter").overheard())
            .await
            .unwrap();
        long.deliver("room", Message::say("@bot hi")).await.unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "room".into(),
                texts: vec!["chatter".into(), "@bot hi".into()],
            }
        );
        hub.shutdown().await;
    }

    /// Takes what arrived meanwhile once its gate opens, and answers with all of it.
    struct Steered {
        gate: Arc<Semaphore>,
    }

    impl Turns for Steered {
        async fn turn(
            &self,
            _: &ContextId,
            arrivals: &[Message],
            _: &Watchers,
            steer: &Steer,
        ) -> Result<String, TurnError> {
            self.gate.acquire().await.expect("never closed").forget();
            let mut texts: Vec<String> = arrivals.iter().map(|it| it.text()).collect();
            texts.extend(steer.take().into_iter().map(|it| it.text()));
            Ok(texts.join(" + "))
        }
    }

    #[tokio::test]
    async fn what_arrives_during_a_turn_can_join_it_and_shares_its_answer() {
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Steered { gate: gate.clone() });
        let first = hub
            .ask("room", Message::say("deploy it").identified("m1"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = hub
            .ask("room", Message::say("the staging one").identified("m2"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.add_permits(1);
        let first = timeout(Duration::from_secs(5), first)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let second = timeout(Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.text, "deploy it + the staging one");
        assert_eq!(first.message_id, second.message_id);
        hub.shutdown().await;
    }

    #[tokio::test]
    async fn arrivals_that_wait_become_one_turn() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("chat", gate.clone()));

        hub.deliver("chat", Message::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["one".into()],
            }
        );

        // Two more arrive while the first turn is still inside its gate: no second turn
        // starts, and the next one is handed both of them.
        hub.deliver("chat", Message::say("two")).await.unwrap();
        hub.deliver("chat", Message::say("three")).await.unwrap();
        gate.add_permits(2);

        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["two".into(), "three".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        hub.shutdown().await;
    }

    /// The motivating case: while a turn is answering, a person says
    /// something new. The running turn is cancelled, so it reads nothing
    /// from its steer, and the batch it was answering leads a turn of its
    /// own — the new message and the preempted one in arrival order, their
    /// waiters answered by that turn rather than failing with the cancelled
    /// one.
    #[tokio::test]
    async fn a_person_message_preempts_the_running_turn_and_leads_the_next() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(
            Scripted::new(notes)
                .gated("chat", gate.clone())
                .preempting("chat")
                .taking(),
        );
        let first = hub.ask("chat", Message::say("first")).await.unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into()]
            }
        );
        let second = hub
            .ask("chat", Message::say("correction").by("discord:@1"))
            .await
            .unwrap();
        // Let the serve task offer the arrival to the running turn.
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.add_permits(2);
        assert_eq!(
            next(&mut saw).await,
            Saw::Failed("chat".into()),
            "the preempting arrival cancels the turn"
        );
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into(), "correction".into()]
            },
            "the next turn carries the batch the cancelled one was handed"
        );
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));
        assert_eq!(
            first.await.unwrap().unwrap().text,
            "chat heard first + correction",
            "the preempted asker is answered by the turn that replaced it"
        );
        assert_eq!(second.await.unwrap().unwrap().text, "chat heard first + correction");
        hub.shutdown().await;
    }

    /// The cancel route, mid-turn: the same treatment as a preempt, from the
    /// other caller — the turn stops, its batch leads the next one, and its
    /// waiter waits for that answer instead of being told the turn failed.
    #[tokio::test]
    async fn a_cancel_route_hands_its_batch_to_the_next_turn() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("chat", gate.clone()));
        let first = hub.ask("chat", Message::say("first")).await.unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into()]
            }
        );
        assert!(
            hub.cancel(&ContextId::from("chat")).await,
            "the running turn is flagged"
        );
        gate.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Failed("chat".into()));
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into()]
            },
            "the cancelled batch is asked again rather than lost"
        );
        gate.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));
        assert_eq!(
            first.await.unwrap().unwrap().text,
            "chat heard first",
            "the stopped asker is answered, not told it failed"
        );
        hub.shutdown().await;
    }

    /// A turn that had already taken a steer when a later arrival cancelled
    /// it hands that steer back: the abandoned run never saved it, so the
    /// next turn carries the batch it was answering, the steer it took and
    /// what waited, in arrival order.
    #[tokio::test]
    async fn a_cancelled_turn_hands_back_what_it_took() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let after = Arc::new(Semaphore::new(0));
        let hub = Hub::new(
            Scripted::new(notes)
                .gated("chat", gate.clone())
                .taking()
                .held_after("chat", after.clone()),
        );
        let first = hub.ask("chat", Message::say("first")).await.unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into()]
            }
        );
        let second = hub.ask("chat", Message::say("second")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.add_permits(1);
        // Let the turn take `second` and reach the second hold.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let third = hub.ask("chat", Message::say("third")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // A stop flags the turn exactly as a preempting arrival does.
        assert!(
            hub.flag_cancel(&ContextId::from("chat")),
            "the running turn is flagged"
        );
        after.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Failed("chat".into()));
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["first".into(), "second".into(), "third".into()]
            }
        );
        gate.add_permits(1);
        after.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));
        assert_eq!(
            first.await.unwrap().unwrap().text,
            "chat heard first + second + third",
            "the stopped turn's asker is answered by the next one"
        );
        assert_eq!(
            second.await.unwrap().unwrap().text,
            "chat heard first + second + third"
        );
        assert_eq!(
            third.await.unwrap().unwrap().text,
            "chat heard first + second + third"
        );
        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_leaves_the_context_open() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes).failing(1));

        hub.deliver("chat", Message::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["one".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Failed("chat".into()));

        hub.deliver("chat", Message::say("two"))
            .await
            .expect("the context is still open");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        hub.shutdown().await;
    }

    /// The reply a slot resolved to, or a failure that names the slot that never did.
    async fn answered(slot: oneshot::Receiver<Reply>) -> Reply {
        timeout(Duration::from_secs(5), slot)
            .await
            .expect("the turn should have answered")
            .expect("the context's task should still be there")
    }

    #[tokio::test]
    async fn an_asked_arrival_is_answered_by_its_turn() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let slot = hub
            .ask("chat", Message::say("hello").identified("m1"))
            .await
            .expect("a fresh hub accepts");
        let answer = answered(slot).await.expect("the turn succeeded");
        assert_eq!(answer.text, "chat heard hello");
        assert!(!answer.message_id.is_empty());

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_batch_answers_every_waiter_with_one_answer() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("chat", gate.clone()));

        let first = hub.ask("chat", Message::say("one")).await.unwrap();
        next(&mut saw).await;
        // Both wait behind the first turn, so they are one batch and one turn.
        let second = hub.ask("chat", Message::say("two")).await.unwrap();
        let third = hub.ask("chat", Message::say("three")).await.unwrap();
        gate.add_permits(2);

        let first = answered(first).await.expect("the first turn");
        let second = answered(second).await.expect("the batch");
        let third = answered(third).await.expect("the batch");
        assert_eq!(first.text, "chat heard one");
        assert_eq!(second.text, "chat heard two + three");
        assert_eq!(second.message_id, third.message_id, "one turn, one answer");
        assert_ne!(first.message_id, second.message_id);

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_message_id_already_answered_starts_no_second_turn() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let first = hub
            .ask("chat", Message::say("hello").identified("m1"))
            .await
            .unwrap();
        let first = answered(first).await.expect("the turn");
        assert!(matches!(next(&mut saw).await, Saw::Turn { .. }));
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        // The retry, then something new: only the new one is a turn.
        let retry = hub
            .ask("chat", Message::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(answered(retry).await.expect("the cached answer"), first);
        let fresh = hub
            .ask("chat", Message::say("again").identified("m2"))
            .await
            .unwrap();
        answered(fresh).await.expect("a new turn");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["again".into()],
            },
            "the retry was not handed to a turn"
        );

        hub.shutdown().await;
    }

    /// Every fragment a watch was handed, once its turn is over.
    async fn drained(fragments: &mut mpsc::UnboundedReceiver<Fragment>) -> String {
        let mut text = String::new();
        while let Some(fragment) = timeout(Duration::from_secs(5), fragments.recv())
            .await
            .expect("the turn should have ended its fragments")
        {
            if let Delta::Text(piece) = fragment.delta {
                text.push_str(&piece);
            }
        }
        text
    }

    #[tokio::test]
    async fn a_watcher_sees_the_fragments_then_the_same_answer() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let mut watch = hub
            .watch("chat", Message::say("hello").identified("m1"))
            .await
            .expect("a fresh hub accepts");
        let streamed = drained(&mut watch.fragments).await;
        let answer = answered(watch.reply).await.expect("the turn succeeded");
        assert_eq!(streamed, answer.text, "the fragments add up to the answer");

        // The same id again is answered from the dedupe: no turn, so nothing streams.
        let mut again = hub
            .watch("chat", Message::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(drained(&mut again.fragments).await, "");
        assert_eq!(
            answered(again.reply).await.expect("the cached answer"),
            answer
        );

        // Asked rather than watched, the turn is not streamed and answers the same way.
        let asked = hub.ask("chat", Message::say("plain")).await.unwrap();
        assert_eq!(
            answered(asked).await.expect("the turn").text,
            "chat heard plain"
        );

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_tells_its_waiters_and_forgets_their_ids() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes).failing(1));

        let failed = hub
            .ask("chat", Message::say("hello").identified("m1"))
            .await
            .unwrap();
        assert!(answered(failed).await.is_err());
        // The same id again is a real retry, not a remembered failure.
        let retried = hub
            .ask("chat", Message::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(
            answered(retried).await.expect("the retry ran").text,
            "chat heard hello"
        );

        hub.shutdown().await;
    }

    /// A turn that thinks in two steps: words and a tool call, then the answer.
    struct TwoSteps;

    impl Turns for TwoSteps {
        async fn turn(
            &self,
            _context: &ContextId,
            _arrivals: &[Message],
            watchers: &Watchers,
            _steer: &Steer,
        ) -> Result<String, TurnError> {
            let fragments = [
                (1, Delta::Text("looking ".into())),
                (1, Delta::Text("up".into())),
                (
                    1,
                    Delta::ToolCall {
                        part: 0,
                        name: "lookup".into(),
                    },
                ),
                (
                    1,
                    Delta::Arguments {
                        part: 0,
                        json: "{\"q\":1}".into(),
                    },
                ),
                (
                    1,
                    Delta::ToolCalled {
                        part: 0,
                        id: "c1".into(),
                        name: "lookup".into(),
                        arguments: "{\"q\":1}".into(),
                    },
                ),
                (2, Delta::Text("the ".into())),
                (2, Delta::Text("answer".into())),
            ];
            for (call, delta) in fragments {
                watchers.emit(Fragment { call, delta });
            }
            Ok("the answer".into())
        }
    }

    /// A poster that records what it was asked to say at chat places.
    struct Recording(Arc<Mutex<Vec<(String, String)>>>);

    #[async_trait]
    impl ProgressPoster for Recording {
        fn wants(&self, place: &str) -> bool {
            place.starts_with("discord:")
        }

        async fn progress(&self, place: &str, text: &str) {
            self.0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((place.to_string(), text.to_string()));
        }
    }

    /// The flush rule, end to end: a step that ends in a tool call is said
    /// once, whole — its words and the tool's name, never its arguments —
    /// the finishing step is not said at all (it is the answer, posted by
    /// the surface), and a place the poster does not want hears nothing.
    #[tokio::test]
    async fn a_chat_turns_completed_step_is_said_once_and_its_answer_is_not() {
        let said = Arc::new(Mutex::new(Vec::new()));
        let hub = Hub::new(TwoSteps).with_progress(Arc::new(Recording(Arc::clone(&said))));

        let asked = hub
            .ask("discord:#123", Message::say("look it up"))
            .await
            .unwrap();
        assert_eq!(
            answered(asked).await.expect("the turn").text,
            "the answer",
            "the answer resolves exactly as it did without progress"
        );

        // The one progress message arrives off the answer's path; wait for
        // the drain to say it rather than assuming its scheduling.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            if !said
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty()
            {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "no progress was said");
            tokio::task::yield_now().await;
        }
        assert_eq!(
            *said.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
            [("discord:#123".to_string(), "looking up".to_string())]
        );

        // Elsewhere the same turn says no progress at all.
        let elsewhere = hub
            .ask("a2a:caller", Message::say("look it up"))
            .await
            .unwrap();
        assert_eq!(
            answered(elsewhere).await.expect("the turn").text,
            "the answer"
        );
        hub.shutdown().await;
        assert_eq!(
            said.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len(),
            1,
            "a place the poster does not want hears nothing"
        );
    }
}
