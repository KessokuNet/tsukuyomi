//! The surfaces the bot is plugged into, each one a client of its own A2A wire.
//!
//! A **platform** is one connection to the outside — a terminal, a Discord gateway, the HTTP
//! endpoint other agents call — and every one of them has the same shape: it reads its
//! connection, names each message's context the way its platform does (a Discord channel, a
//! terminal user, an API caller's `contextId`), hands it to its [`Wire`] as the canonical
//! [`Message`], and renders the `Message` it is answered with. It never runs a turn,
//! never touches the store, and never knows another platform exists: the wire is the only
//! door, and the hub behind it is what keeps one context from waiting on another.
//!
//! Each platform gets a wire named after it ([`Platform::name`]), so its contexts live under
//! that name — `discord:#1472…`, `terminal:kaguya`, `a2a:<caller's id>` — and no platform can
//! name another's. A platform whose senders this process vouches for (a chat gateway that
//! authenticated the user) gets a trusted wire that reads who a message is from; one that
//! cannot vouch (the open HTTP endpoint) gets a wire that ignores it ([`Platform::trusted`]).
//!
//! Platforms scale with **connections**, not conversations: one Discord gateway carries every
//! channel the bot is in, and each channel is a `contextId` on that one wire.
//!
//! A chat platform **sends without waiting** for the previous answer. Messages that arrive
//! while a turn runs are batched by the hub into the next turn, and every one of them is
//! answered with that turn's one `Message`; the platform renders an answer the first time it
//! sees its `messageId` and never again ([`Seen`]), so a batch of three is answered once.
//!
//! * [`terminal`] — stdin in, stdout out; the context is the user's name.
//! * [`discord`] — a twilight gateway shard; a channel is a context, and the bot answers what
//!   is addressed to it: a DM or a mention.
//! * [`a2a`] — the HTTP endpoint: the SDK's JSON-RPC and REST bindings and the agent card.
//! * [`a2a_client`] — the outbound half: calling another agent's endpoint as a peer, and
//!   the `a2a` tool that hands the model that reach.
//! * [`openai`] — OpenAI's `/v1` on that same endpoint: models, Chat Completions and Responses,
//!   streamed as the model writes.
//! * [`webhook`] — the authenticated `POST /wake` routes that insert a wake for a named
//!   place, served on the [`a2a`] listener behind their own token; the clock runs the wake
//!   and the owning platform posts the answer there.
//!
//! # The platform's own API
//!
//! What a platform can do is more than answering: edit a message, open a thread, pin, upload.
//! None of that is a tool of ours — the agent calls the platform's API as the platform
//! documents it, through `call`: `channel` names the platform, `method` and
//! `params` are the API's own, and the token never leaves the platform ([`Platform::call`]).
//! Beside it are the other channel actions, `send` and `react`, which take an address — the
//! platform's name, a colon, and what only the platform reads ([`Actions`]). A model was trained on Discord's REST API; it was not trained on a
//! `pin_message` we would have invented.
//!
//! Every message a turn reads is headed by its own address, so the agent can reply to it or
//! react to it without being told how.

pub mod a2a;
pub mod a2a_client;
pub mod delta;
pub mod discord;
pub mod openai;
pub mod trace;
pub mod terminal;
pub mod webhook;

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::watch;
use tsukuyomi_core::{ToolDef, ToolHost};

use tsukuyomi_store::Memories;

use crate::channels::{Message, Part, parts_text};
use crate::wire::Wire;

/// One send, as the outbox keeps it: the row is written before the platform
/// is called and settled by its answer (0017).
///
/// Both send paths go through here — the `send` tool (`Actions`) and a
/// wake's answer (`Poster`) — so the record-before-send rule lives in one
/// place. A store that will not record degrades loudly: the send still
/// happens (a message is never lost for the database's sake), and the
/// missing row is one warning, not a silent gap.
#[derive(Clone)]
pub struct Sending {
    memories: Option<Memories>,
}

impl Sending {
    /// A sender over `memories`, or over nothing when there is no store to
    /// record into (tests, a checkout without one).
    pub fn new(memories: Option<Memories>) -> Self {
        Self { memories }
    }

    /// Say `text` at `to` on `platform`, recording the attempt first.
    ///
    /// Answers with the new message's address, as `Platform::send` does.
    pub async fn send(
        &self,
        platform: &Arc<dyn Platform>,
        place: &str,
        to: &str,
        text: &str,
    ) -> Result<String, Error> {
        let recorded = self.record(platform, place, to, text).await;
        let outcome = platform.send(to, text).await;
        self.settle(place, recorded.as_deref(), &outcome).await;
        outcome
    }

    /// Say `parts` at `to` on `platform`, recording the attempt first.
    ///
    /// The row keeps the parts' text projection ([`parts_text`]), exactly as
    /// a text send keeps its text; the parts themselves go to the platform,
    /// which attaches what it can and says the rest in words.
    pub async fn send_parts(
        &self,
        platform: &Arc<dyn Platform>,
        place: &str,
        to: &str,
        parts: &[Part],
    ) -> Result<String, Error> {
        let recorded = self.record(platform, place, to, &parts_text(parts)).await;
        let outcome = platform.send_parts(to, parts).await;
        self.settle(place, recorded.as_deref(), &outcome).await;
        outcome
    }

    /// The attempt's record, or `None` when there is no store (or it refused).
    async fn record(
        &self,
        platform: &Arc<dyn Platform>,
        place: &str,
        to: &str,
        text: &str,
    ) -> Option<String> {
        match &self.memories {
            Some(memories) => match memories
                .record_send(place, platform.name(), to, text)
                .await
            {
                Ok(id) => Some(id),
                Err(error) => {
                    tracing::warn!(%error, place, "a send was not recorded before it was made");
                    None
                }
            },
            None => None,
        }
    }

    /// Settle the attempt's row by how the platform answered.
    async fn settle(
        &self,
        place: &str,
        recorded: Option<&str>,
        outcome: &Result<String, Error>,
    ) {
        if let (Some(memories), Some(id)) = (&self.memories, recorded) {
            let settled = match outcome {
                Ok(sent) => memories.mark_sent(id, sent).await,
                Err(error) => memories.mark_failed(id, &error.to_string()).await,
            };
            if let Err(error) = settled {
                tracing::warn!(%error, place, "a send's end was not kept");
            }
        }
    }
}

/// Where a platform's runtime-created forms live, behind the store: the
/// modal JSON text stored under a form's name, or `None` when there is no
/// stored form of that name.
///
/// The seam a platform that opens forms by name (Discord's `form:<name>`
/// buttons) is handed at wiring, over the store's form rows — the platform
/// never touches the store itself, and what the text *is* (a modal's data)
/// is the platform's own business, validated where it opens it. A stored
/// form overrides a shipped folder file of the same name; `None` is the
/// platform's cue to fall back to its files. An error is the source not
/// answering, which the platform reports as the stored form failing, not
/// as its absence.
#[async_trait]
pub trait FormSource: Send + Sync + 'static {
    /// The stored form `name`'s modal JSON text, or `None` when the source
    /// holds no form of that name.
    async fn form(&self, name: &str) -> Result<Option<String>, Error>;
}

/// What a person is called, behind the store: the `name` their `person` row
/// holds, or `None` when it holds none.
///
/// The seam a platform is handed at wiring, so a speaker arrives named instead
/// of arriving as the id the platform handed out, which a model cannot tell
/// from another id. The platform never touches the store itself; a name the
/// store does not hold is its cue to use the name the wire gave instead. An
/// error is the source not answering, which the platform carries on without.
#[async_trait]
pub trait NameSource: Send + Sync + 'static {
    /// The name `address` (`discord:@2545…`) is known by, when the store holds
    /// one.
    async fn name(&self, address: &str) -> Result<Option<String>, Error>;
}

/// Why a platform stopped, when it was not asked to.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The signal to stop: it turns `true` once, when the bot is shutting down.
pub type Stop = watch::Receiver<bool>;

/// A surface the bot is plugged into.
///
/// `#[async_trait]` stays for one reason: `run` is `async`, and an `async fn` in a trait is not
/// dyn compatible (E0038), while platforms are held as `Arc<dyn Platform>` so that one process
/// can serve them side by side. The attribute boxes the future, which is what makes the trait
/// usable behind a pointer. A platform that is only ever used generically does not need this
/// shape; the hub does.
#[async_trait]
pub trait Platform: Send + Sync + 'static {
    /// What this platform is called: its wire's namespace, and its name in logs. One word,
    /// with no `:` — the wire adds the separator.
    ///
    /// `&'static str`, not `&str`, because the name is a constant. It cannot be a `const fn`:
    /// a trait impl's method may not be `const` on stable (E0379), and an associated const
    /// cannot be read through `dyn Platform`.
    fn name(&self) -> &'static str;

    /// Whether this platform vouches for who its messages are from, so its wire may read
    /// the sender it names. A chat gateway does; an open endpoint does not.
    fn trusted(&self) -> bool {
        true
    }

    /// Whether a turn taking place in one of this platform's contexts may
    /// be said there as it goes — whole progress messages, one per
    /// completed model step, ahead of the answer the surface posts
    /// itself (see `crate::channels::ProgressPoster`). A chat gateway
    /// does; a streaming endpoint does not, because its callers already
    /// receive the turn's events on their own connection.
    fn posts_progress(&self) -> bool {
        false
    }

    /// Serve the platform until its connection closes or `stop` turns `true`.
    ///
    /// Returning means the platform is done and every answer it was owed has been rendered.
    /// An `Err` is a platform that could not keep going; the others keep running.
    async fn run(&self, wire: Arc<Wire>, stop: Stop) -> Result<(), Error>;

    /// Say `text` at `to`, an address of this platform without its `<name>:` — a place, a
    /// message (a reply to it) or a person (a direct message), as the platform spells them.
    /// Answers with the new message's address, again without the name.
    async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
        let _ = (to, text);
        Err(format!("`{}` cannot send on its own; it only answers", self.name()).into())
    }

    /// Say `parts` at `to`: the parts-aware twin of [`Platform::send`].
    ///
    /// The default is the text a platform has always sent — the parts'
    /// projection ([`parts_text`]: text verbatim, data as its JSON, a file
    /// named in a line) through `send`, so a platform that cannot attach
    /// files (the terminal, Delta) keeps working unchanged. A platform that
    /// can attach overrides this and uploads the file parts it can.
    async fn send_parts(&self, to: &str, parts: &[Part]) -> Result<String, Error> {
        self.send(to, &parts_text(parts)).await
    }

    /// Add `emoji` to the message at `message` (an address without the name), or take it away.
    async fn react(&self, message: &str, emoji: &str, remove: bool) -> Result<(), Error> {
        let _ = (message, emoji, remove);
        Err(format!("`{}` has no reactions", self.name()).into())
    }

    /// Call the platform's own API: `method` and `params` as the platform documents them,
    /// answered with what the platform answered. The credential stays inside the platform.
    ///
    /// A platform with no API of its own (the terminal, the A2A endpoint) keeps this default.
    async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        let _ = (method, params);
        Err(format!("`{}` has no API to call", self.name()).into())
    }
}

/// How much of a platform's answer the `call` tool hands back whole, in characters.
const CALL_OUTPUT_CHARS: usize = 16_000;

/// The tools a turn has: the host's, plus the channel actions — `send`, `react` and `call` —
/// each routed to the platform an address or a name points at.
pub struct Actions {
    platforms: BTreeMap<String, Arc<dyn Platform>>,
    tools: Arc<dyn ToolHost>,
    /// How sends are recorded before they are made (see [`Sending`]).
    sending: Sending,
}

impl Actions {
    /// The channel actions over `platforms`, beside every tool `tools` serves.
    pub fn new(platforms: &[Arc<dyn Platform>], tools: Arc<dyn ToolHost>) -> Self {
        Self::with_sending(platforms, tools, Sending::new(None))
    }

    /// The same, recording every send through `sending` first.
    pub fn with_sending(
        platforms: &[Arc<dyn Platform>],
        tools: Arc<dyn ToolHost>,
        sending: Sending,
    ) -> Self {
        Self {
            platforms: platforms
                .iter()
                .map(|platform| (platform.name().to_string(), Arc::clone(platform)))
                .collect(),
            tools,
            sending,
        }
    }

    /// The names of the actions this host answers itself.
    const NAMES: [&'static str; 3] = ["send", "react", "call"];

    /// The channel actions as the model sees them.
    fn definitions(&self) -> Vec<ToolDef> {
        let names: Vec<&str> = self.platforms.keys().map(String::as_str).collect();
        let channels = names.join(", ");
        let object = |properties: Value, required: &[&str]| json!({ "type": "object", "properties": properties, "required": required });
        vec![
            ToolDef::new(
                "send",
                "Say something in a channel. to: a place, message or person address, copied from \
                 a message or the log. A place gets a new message; a message gets a reply; a \
                 person gets a DM. text: Markdown; write <person address> to mention someone. \
                 Returns the new message's address.",
                object(
                    json!({ "to": { "type": "string" }, "text": { "type": "string" } }),
                    &["to", "text"],
                ),
            ),
            ToolDef::new(
                "react",
                "Add an emoji reaction to a message (message address), for example 👀 or a \
                 custom emoji as name:id. remove: true takes it away.",
                object(
                    json!({
                        "message": { "type": "string" },
                        "emoji": { "type": "string" },
                        "remove": { "type": "boolean" }
                    }),
                    &["message", "emoji"],
                ),
            ),
            ToolDef::new(
                "call",
                format!(
                    "Call a platform API method directly, for what send and react do not cover, \
                     for example editing your own message or opening a thread. channel: the \
                     channel account, the part of an address before the first colon (one of: \
                     {channels}). method and params: as the platform's API documents them; on \
                     Discord, method is \"<GET|POST|PUT|PATCH|DELETE> /<path>\" and params is \
                     the JSON body, or the query for GET and DELETE. Returns the platform's \
                     answer as JSON."
                ),
                object(
                    json!({
                        "channel": { "type": "string" },
                        "method": { "type": "string" },
                        "params": { "type": "object" }
                    }),
                    &["channel", "method"],
                ),
            ),
        ]
    }

    /// The platform called `name`.
    fn platform(&self, name: &str) -> tsukuyomi_core::Result<&Arc<dyn Platform>> {
        self.platforms.get(name).ok_or_else(|| {
            let known: Vec<&str> = self.platforms.keys().map(String::as_str).collect();
            refused(format!(
                "no channel `{name}`; the channels are: {}",
                known.join(", ")
            ))
        })
    }

    /// The platform an address belongs to, and the address as that platform spells it.
    fn addressed<'a>(
        &self,
        address: &'a str,
    ) -> tsukuyomi_core::Result<(&Arc<dyn Platform>, &'a str)> {
        let (name, rest) = address.split_once(':').ok_or_else(|| {
            refused(format!(
                "`{address}` is not an address: an address starts with its channel and a colon, \
                 like discord:#123"
            ))
        })?;
        Ok((self.platform(name)?, rest))
    }
}

/// A tool's failure, which the model reads as the call's result.
fn refused(why: impl Into<String>) -> tsukuyomi_core::Error {
    tsukuyomi_core::Error::Tool(why.into())
}

/// The argument `key`, which must be a string.
fn string<'a>(arguments: &'a Value, key: &str) -> tsukuyomi_core::Result<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| refused(format!("this tool needs `{key}`, a string")))
}

#[async_trait]
impl ToolHost for Actions {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        let mut tools = self.tools.definitions().await?;
        tools.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        tools.extend(Actions::definitions(self));
        Ok(tools)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> tsukuyomi_core::Result<Value> {
        let failed = |error: Error| refused(error.to_string());
        match name {
            "send" => {
                let address = string(arguments, "to")?;
                let (platform, to) = self.addressed(address)?;
                let text = string(arguments, "text")?;
                let sent = self
                    .sending
                    .send(platform, address, to, text)
                    .await
                    .map_err(failed)?;
                Ok(Value::String(format!("sent: {}:{sent}", platform.name())))
            }
            "react" => {
                let (platform, message) = self.addressed(string(arguments, "message")?)?;
                let emoji = string(arguments, "emoji")?;
                let remove = arguments.get("remove").and_then(Value::as_bool) == Some(true);
                platform
                    .react(message, emoji, remove)
                    .await
                    .map_err(failed)?;
                Ok(Value::String("ok".into()))
            }
            "call" => {
                let platform = self.platform(string(arguments, "channel")?)?;
                let method = string(arguments, "method")?;
                let params = arguments.get("params").cloned().unwrap_or(json!({}));
                let answer = platform.call(method, params).await.map_err(failed)?;
                let whole = answer.to_string();
                let length = whole.chars().count();
                if length <= CALL_OUTPUT_CHARS {
                    return Ok(answer);
                }
                let first: String = whole.chars().take(CALL_OUTPUT_CHARS).collect();
                Ok(Value::String(format!(
                    "The answer is {length} characters; the first {CALL_OUTPUT_CHARS}:\n{first}"
                )))
            }
            _ => self.tools.execute(name, arguments).await,
        }
    }
}

/// Wait until `stop` says to.
///
/// A dropped sender counts as stopping: nobody is left to say keep going.
pub async fn stopped(stop: &mut Stop) {
    let _ = stop.wait_for(|stopping| *stopping).await;
}

/// The answers a platform has rendered, by `messageId`, so a batch's answer shows once.
#[derive(Default)]
pub struct Seen {
    ids: HashSet<String>,
    order: VecDeque<String>,
}

impl Seen {
    /// How many answer ids are remembered: far more than can be in flight at once.
    const REMEMBERED: usize = 1024;

    /// Whether `id` is new — and remember it if it is.
    pub fn first(&mut self, id: &str) -> bool {
        if !self.ids.insert(id.to_string()) {
            return false;
        }
        self.order.push_back(id.to_string());
        if self.order.len() > Self::REMEMBERED
            && let Some(oldest) = self.order.pop_front()
        {
            self.ids.remove(&oldest);
        }
        true
    }
}

/// A person's message as the canonical message a platform hands its wire
/// ([`Wire::deliver`]): its parts, and who said it.
///
/// No `contextId` and no `messageId` yet: the wire takes the context the
/// platform names beside it and namespaces both. A platform with ids of its
/// own sets `messageId` to the platform's, which is what makes a
/// redelivered message the same arrival rather than a second turn.
pub fn incoming(from: &str, parts: Vec<Part>) -> Message {
    Message {
        role: crate::channels::Role::User,
        parts,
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
    .by(from.to_string())
}

/// [`incoming`] with one text part: the platform that has only words.
pub fn incoming_text(from: &str, text: &str) -> Message {
    incoming(from, vec![Part::text(text)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_is_rendered_the_first_time_only() {
        let mut seen = Seen::default();
        assert!(seen.first("a"));
        assert!(!seen.first("a"));
        assert!(seen.first("b"));
    }

    /// A platform that records what it was asked, for the routing tests.
    struct Echo;

    #[async_trait]
    impl Platform for Echo {
        fn name(&self) -> &'static str {
            "echo"
        }
        async fn run(&self, _wire: Arc<Wire>, _stop: Stop) -> Result<(), Error> {
            Ok(())
        }
        async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
            Ok(format!("{to}/{}", text.len()))
        }
        async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
            Ok(json!({ "method": method, "params": params }))
        }
    }

    struct Nothing;

    #[async_trait]
    impl ToolHost for Nothing {
        async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
            Ok(vec![ToolDef::new("note", "", json!({}))])
        }
        async fn execute(&self, name: &str, _: &Value) -> tsukuyomi_core::Result<Value> {
            Ok(json!(name))
        }
    }

    #[tokio::test]
    async fn an_action_goes_to_the_platform_its_address_or_channel_names() {
        let platforms: Vec<Arc<dyn Platform>> = vec![Arc::new(Echo)];
        let actions = Actions::new(&platforms, Arc::new(Nothing));
        let names: Vec<String> = ToolHost::definitions(&actions)
            .await
            .unwrap()
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["note", "send", "react", "call"]);

        let sent = actions
            .execute("send", &json!({ "to": "echo:#1/2", "text": "hey" }))
            .await
            .unwrap();
        assert_eq!(sent, json!("sent: echo:#1/2/3"));
        let called = actions
            .execute("call", &json!({ "channel": "echo", "method": "GET /x" }))
            .await
            .unwrap();
        assert_eq!(called, json!({ "method": "GET /x", "params": {} }));
        assert_eq!(
            actions.execute("note", &json!({})).await.unwrap(),
            json!("note")
        );

        for wrong in [
            json!({ "to": "nowhere:#1", "text": "x" }),
            json!({ "to": "no colon", "text": "x" }),
            json!({ "to": "echo:#1" }),
        ] {
            assert!(actions.execute("send", &wrong).await.is_err(), "{wrong}");
        }
        let react = json!({ "message": "echo:#1/2", "emoji": "👀" });
        assert!(
            actions.execute("react", &react).await.is_err(),
            "Echo has no reactions"
        );
    }
}
