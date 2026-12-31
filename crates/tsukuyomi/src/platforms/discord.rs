//! Discord, through twilight: one gateway shard, every channel a context.
//!
//! Addresses: a channel (or a thread, which Discord makes a channel) is
//! `discord:#<channel>` and is the context, a message is `discord:#<channel>/<message>` (or
//! `#<channel>/<thread>/<message>`), and a person is `discord:@<user>`. A message's address is
//! its `messageId`, so one the gateway redelivers is the same arrival, not a second turn.
//!
//! # What wakes the bot
//!
//! This platform applies the cheap rules `docs/a2a-native.md` gives an adapter: a **direct
//! message**, a **mention** (of the bot, or of a role it has) and a click on the bot's own
//! component are addressed to it, and wake it. Every other person's message in a channel the
//! bot can see is sent too, marked overheard, and the agent's gate decides it
//! ([`crate::judge`]). A bot's own top-level messages, and every other bot's, are never read —
//! an embed-only message from a bot is as unread as its words, embed text included.
//!
//! What is heard of a person's message is its content (the bot's own mention dropped) and the
//! words of its rich embeds after it — title, description and each field as `name: value` —
//! so a link preview or a card posted with no words of its own is still heard. A reply's
//! referenced message is heard before the reply's own words: its content and rich embeds are
//! wrapped in a block quote (`> ` on every line) attributed to its author on the first line,
//! and its attachments are enriched as the message's own are (images fetched inline); a bot's
//! referenced message is quoted too, replying to the bot being the main case — never-heard
//! bots are about top-level messages. A forwarded message's snapshot is heard too: its
//! content and rich embeds are wrapped in a block quote after the message's own words, and
//! its attachments are enriched as the message's own are. A bot's top-level message is never
//! heard, forwarded or not.
//! An **edit** is
//! a new arrival of the same person, keyed by its edit time (`#<channel>/<message>@<edited>`),
//! so the judge does not reuse the original's verdict and a redelivered update is not a second
//! turn. An update that is no edit — a link preview arriving is the usual one — is nobody
//! speaking: it arrives overheard with only the embed text, once per message
//! (`#<channel>/<message>:preview`), and the judge decides it. Pins and flag flips say
//! nothing and are ignored.
//!
//! # What was missed while the gateway was down
//!
//! Messages sent while the gateway was disconnected never arrive on it, so a restart (or a
//! fresh session) fills them in: before the shard connects, the platform reads through its
//! wire the newest stored arrival id of every conversation on this wire — the known places,
//! `discord:#<channel>` — and after `Ready` it pages each one's history after that id,
//! oldest first, through the same [`answer`] path a live message takes ([`heard`] and the
//! roles check included). A per-channel high-water mark, seeded from those stored ids and
//! advanced by every message live or backfilled, keeps a resume replay or the overlap from
//! firing twice. Known places only: a channel never heard in has no stored arrival and no
//! watermark, so what was said there while the bot was down stays missed — enumerating the
//! bot's guilds is not done. A burst of backfilled addressed messages shows the bot typing
//! while it answers them, exactly as live ones do.
//!
//! # Attachments
//!
//! An image attachment is fetched here, while Discord's signed CDN URL is still fresh, and rides
//! the arrival as inline bytes ([`Part::file_bytes`]) within the one inline bound — bounded per
//! fetch, concurrent across one message's attachments (see [`heard`]). A fetch that fails, times
//! out, answers empty, or passes the bound degrades to the URL part it always was, with a warning
//! naming the attachment; the provider is never handed an expiring Discord URL for an image the
//! bot could fetch, and a later turn replays the bytes from the transcript instead. Non-image
//! attachments are never fetched: they ride as their URL part, told to the turn by name.
//!
//! # What an answer looks like
//!
//! A plain message in the channel the turn was woken in, split at Discord's 2000-character
//! limit (on a line break when there is one). Not a reply: whether a message answers another
//! one is the agent's to decide, as a person decides it, by `send`ing to that message's
//! address. **No mentions are allowed**: what a model writes is not an
//! instruction to ping `@everyone`, and the platform's limits are the platform's to keep.
//!
//! # What the agent does itself
//!
//! `send` posts to a channel, replies to a message, or DMs a person; it refuses a text over the
//! limit rather than cutting it, and lets the agent mention people (never `@everyone` or a
//! role) by writing their address in angle brackets. `send_parts` (the parts-aware twin used
//! for a wake's answer and a turn's own answer) uploads a file part's inline bytes as a real
//! attachment — at most 25 MiB, over which the file is named in the text instead of attached —
//! and a file part at a URI rides as its link, never fetched. `react` adds or takes away a reaction.
//! Everything else — editing a message, opening a thread, pinning — goes through the `call`
//! tool, as Discord's REST API documents them — `"POST /channels/123/threads"` with the
//! JSON body as params ([`Platform::call`]). The request goes out through twilight's client, so
//! it shares the bot's token and its rate limits, and Discord's own error comes back verbatim.
//!
//! # Buttons, menus and forms
//!
//! The agent posts components with `call`. A click on a button, a choice in a menu and a form's
//! submission come back as arrivals in the channel, said in words (what was clicked, its
//! `custom_id`, who did it), and the turn's answer is posted in that channel.
//! Discord shows the person an error unless an interaction is answered within 3 seconds, far
//! less than a turn, so each one is acknowledged first ("the message may change later") and the
//! turn runs after. Its address is the message's with `?interaction=<id>`: a second click on
//! the same message is a second arrival, and a redelivered one is the same.
//!
//! Components on a message that replies to someone are that person's: another person's click
//! is answered with a note only they see ("This one is not for you.") and does not wake the
//! bot. A message that replies to nobody is anyone's, and `[agent].admins` may use any. No table
//! records this; here the reply on Discord is the record.
//!
//! A modal has to be Discord's first answer to the click, so a form cannot wait for a turn
//! either. A button whose `custom_id` is `form:<name>` (or `form:<name>:<extra>`) opens the
//! modal — Discord's modal data, a `title` and `components` — at once, and only its
//! submission wakes the bot: the stored form of that name when the bot was handed a form
//! source ([`FormSource`]), else the bot folder's `forms/<name>.json`. A stored form
//! overrides the shipped file; the file is the fallback. A form whose source cannot be
//! read, or whose data is not a modal's, wakes it with the reason, naming the source.
//!
//! **`/compact` and `/stop`** are the commands this platform registers (see
//! [`register_compact`] and [`register_stop`]): global application commands,
//! upserted by name when the shard first readies — created when absent,
//! updated when a shape drifted, never bulk-deleted, so commands registered
//! outside this codebase stand. An admin (`[agent].admins`) invoking
//! `/compact` compacts the conversation of the channel it was invoked in —
//! a thread is a channel of its own here, so a thread compacts as itself —
//! without waking the bot: no arrival, no judge, no message in the channel.
//! The reply is deferred ephemerally within Discord's three seconds and
//! then edited with the outcome (tokens before and after, or why not). The
//! optional `mode` choice picks the flavor: `summary` (the default) turns
//! the page through a model call; `soft` trims the old tool results past
//! the kept tail, no model call. `/stop` cancels the turn running in the
//! invoking channel the same way — flagged to stop at its next step
//! boundary, checkpoint cleared, nothing posted — or says no turn is
//! running. Anyone else is refused ephemerally and nothing happens.
//!
//! The token comes from `[discord]`'s `env` or `file`, the rule every secret here follows.
//! The bot needs the privileged Message Content intent enabled in the developer portal, or
//! guild messages arrive with empty content.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use twilight_gateway::{
    CloseFrame, Event, EventTypeFlags, Intents, Shard, ShardId, StreamExt as _,
};
use twilight_http::Client;
use twilight_http::request::{Method, RequestBuilder};
use twilight_model::application::interaction::application_command::{
    CommandDataOption, CommandOptionValue,
};
use twilight_model::application::interaction::{Interaction, InteractionData, InteractionType};
use twilight_model::channel::Attachment as DiscordAttachment;
use twilight_model::channel::Message as DiscordMessage;
use twilight_model::channel::message::{
    AllowedMentions, Embed, MentionType, MessageReferenceType, MessageSnapshot,
};
use twilight_model::http::attachment::Attachment;
use twilight_model::id::Id;
use twilight_model::id::marker::{
    ApplicationMarker, ChannelMarker, GuildMarker, MessageMarker, RoleMarker, UserMarker,
};
use twilight_model::user::User;

use super::{Error, FormSource, NameSource, Platform, Seen, Stop, incoming, incoming_text, stopped};
use crate::agent::{WakeGuard, WakeHook};
use crate::channels::{
    CompactError, ContextId, FileSource, MAX_INLINE_FILE_BYTES, Part, PartContent,
    extension_mime_type, part_text, says_nothing,
};
use crate::wire::Wire;

/// The longest message Discord accepts, in characters.
const LIMIT: usize = 2000;

/// The largest file Discord takes as one message's attachment, in bytes:
/// 25 MiB, the free tier's limit. Inline bytes over it are not attached;
/// the message names the file instead (see [`render_parts`]).
const MAX_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;

/// How many attachments Discord takes in one message.
const MAX_ATTACHMENTS: usize = 10;

/// How many messages one history page asks Discord for while backfilling: the
/// most a page holds.
const BACKFILL_PAGE: usize = 100;

/// How many pages one channel may backfill on a reconnect. Past the cap the
/// channel warns and stops: the newest of what was missed stays missed rather
/// than paging a long outage without bound.
const BACKFILL_MAX_PAGES: usize = 10;

/// The application commands this platform registers: their names and
/// descriptions, and `/compact`'s one option's name. The shapes
/// themselves are [`compact_command_body`] and [`stop_command_body`];
/// these are the pieces the handlers and the upsert comparisons read.
const COMPACT_COMMAND: &str = "compact";
const COMPACT_DESCRIPTION: &str = "Compact this conversation";
const COMPACT_MODE_OPTION: &str = "mode";
const STOP_COMMAND: &str = "stop";
const STOP_DESCRIPTION: &str = "Stop the turn running in this channel";

/// How long one image attachment fetch at ingestion may take. The signed CDN
/// URL is freshest on arrival yet still bounds the wait: past this the image
/// degrades to its URL part rather than stalling the arrival behind it.
const IMAGE_FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// A Discord bot connection. Holds the token, so it has no `Debug`.
pub struct Discord {
    token: String,
    http: Arc<Client>,
    /// The DM channel of each person the bot has written to, by user id.
    dms: Mutex<HashMap<String, String>>,
    /// Where the shipped forms a `form:<name>` button opens are kept: the bot folder's
    /// `forms/`. The fallback, under any stored form of the same name.
    forms: Option<PathBuf>,
    /// The runtime-created forms, behind the store ([`FormSource`]): a stored form of a
    /// name overrides the folder file of that name. `None` in a bot wired without one.
    stored_forms: Option<Arc<dyn FormSource>>,
    /// What a speaker is called, behind the store ([`NameSource`]): the name a
    /// `person` row holds for their address. `None` in a bot wired without one.
    names: Option<Arc<dyn NameSource>>,
    /// `[agent].admins`: people whose clicks go through on anyone's components.
    admins: Arc<[String]>,
    /// Where image attachments are fetched at ingestion (see [`ImageFetcher`]).
    images: Arc<dyn ImageFetcher>,
    /// The channels a turn is working in, for the typing sign. On the struct
    /// (not a local of `run`) so a judge-woken turn can show the sign through
    /// the agent's wake hook as well as an addressed arrival can.
    typing: Arc<Typing>,
}

impl Discord {
    /// A connection with the bot token `[discord]` names.
    pub fn new(token: String) -> Self {
        // Two TLS providers are linked into this binary (ring and aws-lc), so rustls has to be
        // told which one before the client builds its connector; a second install is a no-op.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let http = Arc::new(Client::new(token.clone()));
        Self {
            token,
            http,
            dms: Mutex::default(),
            forms: None,
            stored_forms: None,
            names: None,
            admins: Arc::from([]),
            images: Arc::new(HttpImages::new()),
            typing: Arc::new(Typing::default()),
        }
    }

    /// The hook the agent calls when its gate woke an overheard batch (the
    /// judge let it through, a kept verdict woke it, or no judge is
    /// configured): start the typing sign in the context's channel and hold
    /// it for the turn — the returned guard is a [`Working`]. A context that
    /// is not a Discord channel (another surface's, a person) starts nothing
    /// and never panics. An addressed arrival already shows the sign from
    /// `deliver`, so the agent never asks twice.
    pub fn wake_typing(&self) -> WakeHook {
        let typing = Arc::clone(&self.typing);
        let http = Arc::clone(&self.http);
        Arc::new(move |context: &ContextId| -> WakeGuard {
            match wake_channel(context.as_str()) {
                Some(channel) => Box::new(Typing::start(&typing, &http, channel)),
                None => Box::new(()),
            }
        })
    }

    /// The same connection, letting `admins` use components meant for someone else.
    pub fn with_admins(mut self, admins: Vec<String>) -> Self {
        self.admins = admins.into();
        self
    }

    /// The same connection, opening the forms kept in `folder` when their button is clicked.
    pub fn with_forms(mut self, folder: PathBuf) -> Self {
        self.forms = Some(folder);
        self
    }

    /// The same connection, opening a stored form of a name before the folder file of
    /// that name: `source` is where runtime-created forms live, behind the store, so
    /// this platform only ever asks it for a name's modal text ([`FormSource`]).
    pub fn with_form_source(mut self, source: Arc<dyn FormSource>) -> Self {
        self.stored_forms = Some(source);
        self
    }

    /// The same connection, naming a speaker from `source` before the name the wire
    /// gave: the store's `person` rows, behind [`NameSource`], so this platform only
    /// asks an address for its name and never touches the store.
    pub fn with_name_source(mut self, source: Arc<dyn NameSource>) -> Self {
        self.names = Some(source);
        self
    }

    /// One REST request with the bot's token: `path` without its leading `/`, `body` as JSON.
    /// Answers with Discord's JSON, or `null` for an empty answer (a 204).
    async fn rest(&self, verb: Method, path: String, body: Option<&Value>) -> Result<Value, Error> {
        bot_json(&self.http, verb, path, body).await
    }

    /// The DM channel with `user`, opened the first time.
    async fn dm(&self, user: &str) -> Result<String, Error> {
        if let Some(channel) = self.dms.lock().unwrap_or_else(|p| p.into_inner()).get(user) {
            return Ok(channel.clone());
        }
        let opened = self
            .rest(
                Method::Post,
                "users/@me/channels".into(),
                Some(&json!({ "recipient_id": user })),
            )
            .await?;
        let channel = id(&opened)?;
        self.dms
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(user.to_string(), channel.clone());
        Ok(channel)
    }
}

#[async_trait]
impl Platform for Discord {
    fn name(&self) -> &'static str {
        "discord"
    }

    fn posts_progress(&self) -> bool {
        true
    }

    async fn run(&self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        // Where a backfill starts, read before the shard connects: live
        // messages logged after this must not move the start past what came
        // while the gateway was down. The overlap is harmless — the
        // high-water mark below, seeded from these ids, dedupes it.
        let stored = wire.newest_arrivals().await;
        let marks = watermarks(&stored);
        if marks.is_empty() {
            tracing::info!("no stored Discord arrivals; a reconnect backfills nothing");
        }
        let high_water = Arc::new(HighWater(Mutex::new(marks)));
        let http = &self.http;
        let intents = Intents::GUILD_MESSAGES | Intents::DIRECT_MESSAGES | Intents::MESSAGE_CONTENT;
        let mut shard = Shard::new(ShardId::ONE, self.token.clone(), intents);
        let wanted = EventTypeFlags::READY
            | EventTypeFlags::MESSAGE_CREATE
            | EventTypeFlags::MESSAGE_UPDATE
            | EventTypeFlags::INTERACTION_CREATE;

        let seen = Arc::new(Mutex::new(Seen::default()));
        // Updates already turned into arrivals, by the id they arrive under: Discord resends
        // an edit (and a later preview keeps the same edit time), so each edit and each
        // message's one preview is let through once. Its own set, not `seen` above: those ids
        // are the arrivals' own, and `deliver` counts them to post an answer once.
        let updates = Arc::new(Mutex::new(Seen::default()));
        let typing = Arc::clone(&self.typing);
        let roles = Arc::new(Roles::default());
        let mut sends = JoinSet::new();
        // `/compact` is registered on the first `Ready` only: `Ready` fires
        // per reconnect, and re-listing the app's commands on each would be
        // churn for a shape that cannot drift between them.
        let mut registered = false;
        let mut filling: Option<tokio::task::JoinHandle<()>> = None;
        let mut me: Option<Id<UserMarker>> = None;
        loop {
            let event = tokio::select! {
                () = stopped(&mut stop) => {
                    shard.close(CloseFrame::NORMAL);
                    break;
                }
                event = shard.next_event(wanted) => event,
            };
            let Some(event) = event else { break };
            let event = match event {
                Ok(event) => event,
                // The shard reconnects on its own; a receive error is worth a line, not an end.
                Err(error) => {
                    tracing::warn!(%error, "the Discord gateway said something unreadable");
                    continue;
                }
            };
            match event {
                Event::Ready(ready) => {
                    tracing::info!(user = %ready.user.name, id = %ready.user.id, "Discord ready");
                    me = Some(ready.user.id);
                    // The application id `Ready` carries names the command
                    // registry; register the slash commands once, in their
                    // own task, so a slow answer never stalls the shard's
                    // event loop.
                    if !registered {
                        registered = true;
                        let app = ready.application.id;
                        let http = Arc::clone(http);
                        sends.spawn(async move {
                            register_compact(&http, app).await;
                            register_stop(&http, app).await;
                        });
                    }
                    // (Re)connected, so what came while the gateway was down
                    // is filled in from the high-water marks — the stored
                    // ones at startup, advanced live since, which is also
                    // what heals a disconnect mid-run. Its own task, one at
                    // a time: a second `Ready` while one runs stacks none.
                    if filling.as_ref().is_none_or(|task| task.is_finished()) {
                        filling = Some(tokio::spawn(backfill(
                            Arc::clone(http),
                            Arc::clone(&wire),
                            Arc::clone(&seen),
                            Arc::clone(&typing),
                            Arc::clone(&roles),
                            Arc::clone(&self.images),
                            self.names.clone(),
                            Arc::clone(&high_water),
                            ready.user.id,
                            high_water.places(),
                        )));
                    }
                }
                Event::MessageCreate(created) => {
                    // Before `Ready` the bot does not know its own id, so cannot tell a
                    // mention of itself from one of anybody.
                    let Some(me) = me else { continue };
                    // At or below the channel's mark, this message was
                    // already processed — a resume replay, or the overlap
                    // with a backfill — and must not fire twice. The mark
                    // advances here, before `heard`, on every message.
                    if !high_water.admit(created.message.channel_id, created.message.id.get()) {
                        continue;
                    }
                    // Embeds already heard with the message itself are not heard again when
                    // a preview update repeats them. A bot's message is never heard at all
                    // (`heard` returns `None` for it in the spawned task below), embed
                    // words included, so it marks nothing here.
                    if !created.message.author.bot
                        && !embed_text(&created.message.embeds).is_empty()
                    {
                        let _ = updates
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .first(&preview_id(&created.message));
                    }
                    let message_id =
                        format!("#{}/{}", created.message.channel_id, created.message.id);
                    let (wire, http, seen, typing, roles, images, names) = (
                        Arc::clone(&wire),
                        Arc::clone(http),
                        Arc::clone(&seen),
                        Arc::clone(&typing),
                        Arc::clone(&roles),
                        Arc::clone(&self.images),
                        self.names.clone(),
                    );
                    let message = created.message;
                    sends.spawn(async move {
                        // Hearing an image attachment fetches its bytes (see `heard`):
                        // in this spawned task, not the gateway loop, so a slow fetch
                        // never stalls the shard's other events.
                        let Some((parts, addressed)) = heard(&message, me, images.as_ref()).await
                        else {
                            return;
                        };
                        // A mention of a role the bot has is a mention of the bot.
                        let addressed = addressed || roles.mentioned(&http, &message, me).await;
                        answer(
                            wire,
                            http,
                            seen,
                            typing,
                            names.as_deref(),
                            &message,
                            parts,
                            message_id,
                            addressed,
                        )
                        .await;
                    });
                }
                Event::MessageUpdate(updated) => {
                    let Some(me) = me else { continue };
                    let message = updated.0;
                    let arrival = {
                        let mut updates = updates
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        updated_arrival(&message, &mut updates)
                    };
                    let Some(arrival) = arrival else { continue };
                    let (wire, http, seen, typing, roles, images, names) = (
                        Arc::clone(&wire),
                        Arc::clone(http),
                        Arc::clone(&seen),
                        Arc::clone(&typing),
                        Arc::clone(&roles),
                        Arc::clone(&self.images),
                        self.names.clone(),
                    );
                    match arrival {
                        // An edit is the person speaking again: heard in the spawned task
                        // exactly as a create is — its image attachments fetched there
                        // too, from the edit payload's fresh URLs — with the same
                        // role-mention check a create gets.
                        Updated::Edit { message_id } => {
                            sends.spawn(async move {
                                let Some((parts, addressed)) =
                                    heard(&message, me, images.as_ref()).await
                                else {
                                    return;
                                };
                                let addressed =
                                    addressed || roles.mentioned(&http, &message, me).await;
                                answer(
                                    wire,
                                    http,
                                    seen,
                                    typing,
                                    names.as_deref(),
                                    &message,
                                    parts,
                                    message_id,
                                    addressed,
                                )
                                .await;
                            });
                        }
                        // A preview is nobody speaking: overheard whatever the original's
                        // addressed state was, and no role check to run.
                        Updated::Preview { parts, message_id } => {
                            sends.spawn(async move {
                                answer(
                                    wire,
                                    http,
                                    seen,
                                    typing,
                                    names.as_deref(),
                                    &message,
                                    parts,
                                    message_id,
                                    false,
                                )
                                .await;
                            });
                        }
                    }
                }
                Event::InteractionCreate(created) => {
                    sends.spawn(interaction(
                        Arc::clone(&wire),
                        Arc::clone(http),
                        Arc::clone(&seen),
                        Arc::clone(&typing),
                        self.forms.clone(),
                        self.stored_forms.clone(),
                        Arc::clone(&self.admins),
                        created.0,
                    ));
                }
                _ => {}
            }
            // Reap what has finished, so a long-lived connection does not keep every send.
            while sends.try_join_next().is_some() {}
        }
        while sends.join_next().await.is_some() {}
        if let Some(filling) = filling.take() {
            let _ = filling.await;
        }
        Ok(())
    }

    async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
        let length = text.chars().count();
        if length > LIMIT {
            return Err(format!(
                "Discord takes at most {LIMIT} characters in a message, and this is {length}; \
                 shorten it or send it in parts"
            )
            .into());
        }
        let (channel, reply) = match target(to)? {
            Target::Person(user) => (self.dm(&user).await?, None),
            Target::Place { channel, message } => (channel, message),
        };
        let mut body = json!({
            "content": outgoing(text),
            "allowed_mentions": { "parse": ["users"] },
        });
        if let Some(message) = reply {
            body["message_reference"] =
                json!({ "message_id": message, "fail_if_not_exists": false });
        }
        let posted = self
            .rest(
                Method::Post,
                format!("channels/{channel}/messages"),
                Some(&body),
            )
            .await?;
        Ok(format!("#{channel}/{}", id(&posted)?))
    }

    /// The parts-aware send (see [`Platform::send_parts`]): inline file parts
    /// upload as Discord attachments through twilight's `create_message`,
    /// which multipart-uploads them itself; text and data parts (and URI file
    /// parts, as links) join the content, addresses becoming mentions as in
    /// `send`. Unlike `send` this cuts an over-limit content into messages —
    /// it is the path answers take, whose text has always been cut — with the
    /// attachments and any reply riding the first.
    async fn send_parts(&self, to: &str, parts: &[Part]) -> Result<String, Error> {
        let (channel, reply) = match target(to)? {
            Target::Person(user) => (self.dm(&user).await?, None),
            Target::Place { channel, message } => (channel, message),
        };
        let rendered = render_parts(parts);
        let content = outgoing(&rendered.content);
        post_rendered(
            &self.http,
            &channel,
            reply.as_deref(),
            &content,
            &rendered.attachments,
            true,
        )
        .await
    }

    async fn react(&self, message: &str, emoji: &str, remove: bool) -> Result<(), Error> {
        let Target::Place {
            channel,
            message: Some(id),
        } = target(message)?
        else {
            return Err(format!("`{message}` is not a message's address").into());
        };
        let emoji: String = form_urlencoded::byte_serialize(reaction(emoji).as_bytes()).collect();
        let path = format!("channels/{channel}/messages/{id}/reactions/{emoji}/@me");
        let verb = if remove { Method::Delete } else { Method::Put };
        self.rest(verb, path, None).await?;
        Ok(())
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        let (verb, path) = route(method, &params)?;
        let body = (!matches!(verb, Method::Get | Method::Delete)).then_some(&params);
        self.rest(verb, path, body).await
    }
}

/// Where an address points, as Discord needs it.
#[derive(Debug, PartialEq)]
enum Target {
    /// A channel or thread, and the message in it to reply to.
    Place {
        channel: String,
        message: Option<String>,
    },
    /// A person, reached by DM.
    Person(String),
}

/// An address (without `discord:`) as a target: `#c`, `#c/m`, `#c/thread/m` or `@user`. A
/// click's address is its message's with `?interaction=<id>`, which points at the message.
fn target(address: &str) -> Result<Target, Error> {
    let address = address
        .split_once('?')
        .map_or(address, |(address, _)| address);
    let bad = || -> Error {
        format!(
            "`discord:{address}` is not a Discord address: #<channel>, #<channel>/<message>, \
             #<channel>/<thread>/<message> or @<user>"
        )
        .into()
    };
    let numeric = |part: &&str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if let Some(user) = address.strip_prefix('@') {
        return numeric(&user)
            .then(|| Target::Person(user.to_string()))
            .ok_or_else(bad);
    }
    let parts: Vec<&str> = address
        .strip_prefix('#')
        .ok_or_else(bad)?
        .split('/')
        .collect();
    if !parts.iter().all(numeric) {
        return Err(bad());
    }
    let (channel, message) = match parts.as_slice() {
        [channel] => (channel, None),
        [channel, message] => (channel, Some(message)),
        // In a thread: Discord makes the thread a channel of its own.
        [_, thread, message] => (thread, Some(message)),
        _ => return Err(bad()),
    };
    Ok(Target::Place {
        channel: channel.to_string(),
        message: message.map(|message| message.to_string()),
    })
}

/// The channel a context is a turn in, for the typing sign: `discord:#<channel>`
/// (a thread is a channel of its own, so it is the same shape), parsed the way
/// an address is — `#<channel>/<message>` is its channel, `#<channel>/<thread>/<message>`
/// the thread's. Anything else (another surface, a person, garbage) is none:
/// no sign is shown, and nothing panics.
fn wake_channel(context: &str) -> Option<Id<ChannelMarker>> {
    let channel = match target(context.strip_prefix("discord:")?).ok()? {
        Target::Place { channel, .. } => channel,
        Target::Person(_) => return None,
    };
    channel.parse::<u64>().ok().map(Id::new)
}

/// The text as Discord takes it: a person or channel address in angle brackets (also with an
/// extra `@`) becomes a mention.
fn outgoing(text: &str) -> String {
    text.replace("<@discord:@", "<@")
        .replace("<discord:@", "<@")
        .replace("<@discord:#", "<#")
        .replace("<discord:#", "<#")
}

/// Parts as a Discord message carries them: the content lines (text parts
/// verbatim, data parts as their JSON — [`Message::text`]'s projection — and
/// a file at a URI as its naming line, link included, never fetched) and the
/// attachments, from file parts held inline within Discord's limits.
///
/// [`Message::text`]: crate::channels::Message::text
struct Rendered {
    content: String,
    attachments: Vec<Attachment>,
}

fn render_parts(parts: &[Part]) -> Rendered {
    let mut lines: Vec<String> = Vec::new();
    let mut attachments: Vec<Attachment> = Vec::new();
    for part in parts {
        match &part.content {
            PartContent::Text(text) => lines.push(text.clone()),
            PartContent::Data(value) => lines.push(value.to_string()),
            PartContent::File(file) => match &file.source {
                FileSource::Uri(_) => lines.push(part_text(part)),
                FileSource::Bytes(bytes) => {
                    let name = attachment_name(file.name.as_deref());
                    if bytes.len() > MAX_ATTACHMENT_BYTES {
                        lines.push(format!(
                            "[file: {name} is {} bytes, over the 25 MiB Discord attachment limit; not attached]",
                            bytes.len()
                        ));
                    } else if attachments.len() >= MAX_ATTACHMENTS {
                        lines.push(format!(
                            "[file: {name} not attached: Discord takes at most {MAX_ATTACHMENTS} attachments in one message]"
                        ));
                    } else {
                        let id = attachments.len() as u64;
                        attachments.push(Attachment::from_bytes(name, bytes.clone(), id));
                    }
                }
            },
        }
    }
    Rendered {
        content: lines.join("\n"),
        attachments,
    }
}

/// A file part's name as an attachment's filename: its last path piece, or
/// `unnamed` when it has none — Discord refuses a filename that is a path.
fn attachment_name(name: Option<&str>) -> String {
    name.unwrap_or_default()
        .rsplit(|c| c == '/' || c == '\\')
        .next()
        .filter(|piece| !piece.is_empty())
        .unwrap_or("unnamed")
        .to_string()
}

/// Post `content` at `channel` — cut at Discord's limit, the attachments and
/// the reply (`message`, an id) riding the first piece — and answer with the
/// last message's address, `#<channel>/<message>`. `allow_users` lets a
/// person the content names be mentioned (a `send`); without it nobody is
/// (a turn's answer, which never pings by writing a name).
async fn post_rendered(
    http: &Client,
    channel: &str,
    message: Option<&str>,
    content: &str,
    attachments: &[Attachment],
    allow_users: bool,
) -> Result<String, Error> {
    let numeric = |part: &str| -> Result<u64, Error> {
        part.parse()
            .map_err(|error| format!("`{part}` is not a Discord id: {error}").into())
    };
    let channel_id: Id<ChannelMarker> = Id::new(numeric(channel)?);
    let reply = message
        .map(|message| numeric(message).map(Id::<MessageMarker>::new))
        .transpose()?;
    let mentions = if allow_users {
        AllowedMentions {
            parse: vec![MentionType::Users],
            ..Default::default()
        }
    } else {
        AllowedMentions::default()
    };
    let mut pieces = chunks(content, LIMIT);
    if pieces.is_empty() {
        pieces.push(String::new());
    }
    let mut posted = String::new();
    for (index, piece) in pieces.iter().enumerate() {
        let mut post = http
            .create_message(channel_id)
            .allowed_mentions(Some(&mentions));
        if !piece.is_empty() {
            post = post.content(piece);
        }
        if index == 0 {
            if !attachments.is_empty() {
                post = post.attachments(attachments);
            }
            if let Some(reply) = reply {
                post = post.reply(reply);
            }
        }
        let sent = post.await?;
        posted = format!("#{channel}/{}", sent.model().await?.id);
    }
    Ok(posted)
}

/// An emoji as a reaction's path takes it: unicode as it is, a custom one as `name:id`.
fn reaction(emoji: &str) -> &str {
    let emoji = emoji.trim();
    emoji
        .strip_prefix("<a:")
        .or_else(|| emoji.strip_prefix("<:"))
        .and_then(|custom| custom.strip_suffix('>'))
        .unwrap_or(emoji)
}

/// The `id` of what Discord answered with.
fn id(answer: &Value) -> Result<String, Error> {
    answer
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| format!("Discord answered without an id: {answer}").into())
}

/// `"<VERB> /<path>"` as twilight's method and its path, with `params` as the query when the
/// verb has no body.
fn route(method: &str, params: &Value) -> Result<(Method, String), Error> {
    let usage = || -> Error {
        format!(
            "call takes \"<GET|POST|PUT|PATCH|DELETE> /<path>\", for example \
             \"POST /channels/123/threads\"; got {method:?}"
        )
        .into()
    };
    let (verb, path) = method.trim().split_once(' ').ok_or_else(usage)?;
    let verb = match verb {
        "GET" => Method::Get,
        "POST" => Method::Post,
        "PUT" => Method::Put,
        "PATCH" => Method::Patch,
        "DELETE" => Method::Delete,
        _ => return Err(usage()),
    };
    let path = path.trim();
    let mut path = match path.strip_prefix('/') {
        Some(path) if !path.is_empty() && !path.contains(char::is_whitespace) => path.to_string(),
        _ => return Err(usage()),
    };
    if matches!(verb, Method::Get | Method::Delete)
        && let Some(fields) = params.as_object()
        && !fields.is_empty()
    {
        let mut query = form_urlencoded::Serializer::new(String::new());
        for (key, value) in fields {
            match value {
                Value::String(text) => query.append_pair(key, text),
                other => query.append_pair(key, &other.to_string()),
            };
        }
        path.push(if path.contains('?') { '&' } else { '?' });
        path.push_str(&query.finish());
    }
    Ok((verb, path))
}

/// Send one message through the wire, and post the answer the first time it is seen.
/// `message_id` is the arrival's own: a create's plain `#<channel>/<message>`, an edit's with
/// its edit time, a preview's with `:preview` — creates, edits and previews of one message are
/// three arrivals the judge must not confuse.
async fn answer(
    wire: Arc<Wire>,
    http: Arc<Client>,
    seen: Arc<Mutex<Seen>>,
    typing: Arc<Typing>,
    names: Option<&dyn NameSource>,
    message: &DiscordMessage,
    parts: Vec<Part>,
    message_id: String,
    addressed: bool,
) {
    let channel: Id<ChannelMarker> = message.channel_id;
    let person = format!("discord:@{}", message.author.id);
    // The name the store keeps for this person, else the one Discord gave: a
    // speaker arrives named either way, never as a snowflake alone.
    let stored = match names {
        Some(names) => names.name(&person).await.unwrap_or_else(|error| {
            tracing::warn!(%error, %person, "a Discord speaker's name was not read");
            None
        }),
        None => None,
    };
    let named_by = stored.unwrap_or_else(|| display_name(&message.author));
    let mut sent = incoming(&person, parts).named(named_by);
    sent.message_id = Some(message_id);
    if !addressed {
        sent = sent.overheard();
    }
    // Overheard, the judge may let it pass: no typing is shown for it yet.
    // If the gate wakes it, the agent's wake hook starts the sign then
    // (`Discord::wake_typing`), so the channel sees typing from the wake on.
    let typing = addressed.then_some(typing);
    deliver(wire, http, seen, typing, channel, sent).await
}

/// Send `sent` through the wire, and post the answer in `channel` the first time it is seen.
/// With `typing`, the channel shows the bot typing for as long as the turn works.
async fn deliver(
    wire: Arc<Wire>,
    http: Arc<Client>,
    seen: Arc<Mutex<Seen>>,
    typing: Option<Arc<Typing>>,
    channel: Id<ChannelMarker>,
    sent: crate::channels::Message,
) {
    let working = typing.map(|typing| Typing::start(&typing, &http, channel));
    // The canonical answer, not the A2A rendering: a file part on it would
    // not survive that rendering, and this is the platform that attaches it.
    let answered = wire.deliver_answered(&format!("#{channel}"), sent).await;
    drop(working);
    let answer = match answered {
        Ok(answer) => answer,
        Err(error) => {
            tracing::error!(%error, %channel, "a Discord message was not answered");
            return;
        }
    };
    let first = seen
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .first(&answer.message_id);
    let rendered = render_parts(&answer.parts);
    // An answer that says nothing — empty, or exactly `NO_REPLY` — posts
    // nothing; an attachment is speech of its own, so it still posts.
    if !first || (says_nothing(&rendered.content) && rendered.attachments.is_empty()) {
        return;
    }
    if let Err(error) = post_rendered(
        &http,
        &channel.to_string(),
        None,
        &rendered.content,
        &rendered.attachments,
        false,
    )
    .await
    {
        tracing::error!(%error, %channel, "an answer could not be posted to Discord");
    }
}

/// How often the typing sign is renewed: Discord shows it for 10 seconds, or until the bot
/// posts in the channel.
const TYPING_EVERY: std::time::Duration = std::time::Duration::from_secs(8);

/// The channels a turn is working in, each with how many: while any is, the channel shows the
/// bot typing, from one loop per channel however many turns wait there.
#[derive(Default)]
struct Typing {
    working: Mutex<HashMap<Id<ChannelMarker>, usize>>,
}

/// One turn working in a channel; dropping it says the turn is done.
struct Working {
    typing: Arc<Typing>,
    channel: Id<ChannelMarker>,
}

impl Typing {
    /// A turn starts working in `channel`. The first one starts the loop that keeps the sign
    /// up; the loop ends on its own when the last one is dropped.
    fn start(typing: &Arc<Typing>, http: &Arc<Client>, channel: Id<ChannelMarker>) -> Working {
        // A loop runs for as long as the channel has an entry, even at 0 while it sleeps, so
        // only a channel with none needs a new one.
        let first = {
            let mut working = typing.lock();
            match working.get_mut(&channel) {
                Some(count) => {
                    *count += 1;
                    false
                }
                None => {
                    working.insert(channel, 1);
                    true
                }
            }
        };
        if first {
            let (typing, http) = (Arc::clone(typing), Arc::clone(http));
            tokio::spawn(async move {
                loop {
                    {
                        let mut working = typing.lock();
                        if working.get(&channel).is_none_or(|count| *count == 0) {
                            working.remove(&channel);
                            return;
                        }
                    }
                    if let Err(error) = http.create_typing_trigger(channel).await {
                        tracing::debug!(%error, %channel, "the typing sign could not be shown");
                    }
                    tokio::time::sleep(TYPING_EVERY).await;
                }
            });
        }
        Working {
            typing: Arc::clone(typing),
            channel,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<Id<ChannelMarker>, usize>> {
        self.working
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        if let Some(count) = self.typing.lock().get_mut(&self.channel) {
            *count = count.saturating_sub(1);
        }
    }
}

/// One REST request with the bot's token over a bare `http` handle: `path`
/// without its leading `/`, `body` as JSON. Answers with Discord's JSON, or
/// `null` for an empty answer (a 204). [`Discord::rest`] is this over the
/// struct's own client; the registration below runs in a spawned task that
/// holds only the client.
async fn bot_json(
    http: &Client,
    verb: Method,
    path: String,
    body: Option<&Value>,
) -> Result<Value, Error> {
    let mut request = RequestBuilder::raw(verb, path);
    if let Some(body) = body {
        request = request.json(body);
    }
    let response = http.request::<Value>(request.build()?).await?;
    let answer = response.bytes().await?;
    if answer.is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_slice(&answer)?)
}

/// `/compact` as Discord should know it: one global chat-input command with
/// an optional `mode` string choice — `summary` (the default when omitted)
/// or `soft`. The upsert comparison ([`compact_upsert`]) reads this shape.
fn compact_command_body() -> Value {
    json!({
        "name": COMPACT_COMMAND,
        "description": COMPACT_DESCRIPTION,
        "type": 1,
        "options": [{
            "name": COMPACT_MODE_OPTION,
            "description": "summary (default): turn the page with a model call; soft: trim old tool results, no model call",
            "type": 3,
            "required": false,
            "choices": [
                { "name": "summary", "value": "summary" },
                { "name": "soft", "value": "soft" },
            ],
        }],
    })
}

/// What registering `/compact` should do, given the commands Discord already
/// has for this application (the `GET` answer): create it when ours is
/// absent, update the row when ours drifted from [`compact_command_body`]'s
/// shape, and leave it — and every other command — alone when it matches.
/// Other commands are never deleted: this app may carry commands registered
/// outside this codebase.
#[derive(Debug, PartialEq)]
enum CompactUpsert {
    /// No `/compact` row: create it.
    Create,
    /// Ours exists under this id but with a different shape: patch it.
    Update(String),
    /// Ours exists with this shape: nothing to do.
    Current,
}

/// [`compact_upsert`]'s decision over the `GET` answer. A row matches when
/// its name, description, type and options read as [`compact_command_body`]
/// says — Discord's own extra fields (`version`, `application_id`, …) are
/// not shape. A row with no id to patch is treated as absent: the create
/// then fails loudly in Discord's answer rather than silently, which the
/// caller logs.
fn compact_upsert(existing: &Value) -> CompactUpsert {
    let Some(commands) = existing.as_array() else {
        return CompactUpsert::Create;
    };
    let Some(row) = commands
        .iter()
        .find(|command| command.get("name").and_then(Value::as_str) == Some(COMPACT_COMMAND))
    else {
        return CompactUpsert::Create;
    };
    let wanted = compact_command_body();
    let same = row.get("description").and_then(Value::as_str)
        == wanted.get("description").and_then(Value::as_str)
        && row.get("type").and_then(Value::as_u64) == wanted.get("type").and_then(Value::as_u64)
        && option_shapes(row.get("options")) == option_shapes(wanted.get("options"));
    if same {
        return CompactUpsert::Current;
    }
    match row.get("id").and_then(Value::as_str) {
        Some(id) => CompactUpsert::Update(id.to_string()),
        None => CompactUpsert::Create,
    }
}

/// `/stop` as Discord should know it: one global chat-input command with
/// no options — there is nothing to choose when asked to stop.
fn stop_command_body() -> Value {
    json!({
        "name": STOP_COMMAND,
        "description": STOP_DESCRIPTION,
        "type": 1,
    })
}

/// [`stop_upsert`]'s decision over the `GET` answer, mirroring
/// [`compact_upsert`]'s: a row matches when its name, description and type
/// read as [`stop_command_body`] says. `CompactUpsert` is reused as the
/// shared upsert verdict naming.
fn stop_upsert(existing: &Value) -> CompactUpsert {
    let Some(commands) = existing.as_array() else {
        return CompactUpsert::Create;
    };
    let Some(row) = commands
        .iter()
        .find(|command| command.get("name").and_then(Value::as_str) == Some(STOP_COMMAND))
    else {
        return CompactUpsert::Create;
    };
    let wanted = stop_command_body();
    let same = row.get("description").and_then(Value::as_str)
        == wanted.get("description").and_then(Value::as_str)
        && row.get("type").and_then(Value::as_u64) == wanted.get("type").and_then(Value::as_u64)
        && option_shapes(row.get("options")) == option_shapes(wanted.get("options"));
    if same {
        return CompactUpsert::Current;
    }
    match row.get("id").and_then(Value::as_str) {
        Some(id) => CompactUpsert::Update(id.to_string()),
        None => CompactUpsert::Create,
    }
}

/// An options array as a comparable shape: each option's name, whether it is
/// required (absent reads false, as Discord means it), and its choices'
/// name/value pairs. Anything else about an option is not shape. A missing
/// or non-array `options` reads as no options.
fn option_shapes(options: Option<&Value>) -> Vec<(String, bool, Vec<(String, String)>)> {
    let Some(options) = options.and_then(Value::as_array) else {
        return Vec::new();
    };
    options
        .iter()
        .map(|option| {
            let text = |field: &str| {
                option
                    .get(field)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            };
            let choices = option
                .get("choices")
                .and_then(Value::as_array)
                .map(|choices| {
                    choices
                        .iter()
                        .map(|choice| {
                            (
                                choice
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                                choice
                                    .get("value")
                                    .and_then(|value| match value {
                                        Value::String(text) => Some(text.clone()),
                                        Value::Number(number) => Some(number.to_string()),
                                        _ => None,
                                    })
                                    .unwrap_or_default(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            (
                text("name"),
                option
                    .get("required")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                choices,
            )
        })
        .collect()
}

/// Register `/compact` for `app` if Discord does not already have this shape
/// of it: list the app's global commands, then create or patch by
/// [`compact_upsert`]. Upsert-by-name only — nothing else is touched. Every
/// failure is a warning naming the step, never a startup failure: a bot that
/// could not register a command still answers messages, it just cannot be
/// slash-compacted until a later start manages it.
async fn register_compact(http: &Client, app: Id<ApplicationMarker>) {
    let commands = format!("applications/{app}/commands");
    let existing = match bot_json(http, Method::Get, commands.clone(), None).await {
        Ok(existing) => existing,
        Err(error) => {
            tracing::warn!(
                %error,
                %app,
                "listing Discord application commands failed; /compact is not registered this startup"
            );
            return;
        }
    };
    let body = compact_command_body();
    match compact_upsert(&existing) {
        CompactUpsert::Current => {
            tracing::debug!(%app, "/compact is already registered with this shape");
        }
        CompactUpsert::Create => match bot_json(http, Method::Post, commands, Some(&body)).await {
            Ok(_) => tracing::info!(%app, "registered the /compact application command"),
            Err(error) => {
                tracing::warn!(%error, %app, "registering /compact failed")
            }
        },
        CompactUpsert::Update(id) => {
            let path = format!("{commands}/{id}");
            match bot_json(http, Method::Patch, path, Some(&body)).await {
                Ok(_) => tracing::info!(%app, %id, "updated the /compact application command"),
                Err(error) => tracing::warn!(%error, %app, %id, "updating /compact failed"),
            }
        }
    }
}

/// Register `/stop` for `app` if Discord does not already have this shape
/// of it, as [`register_compact`] does for `/compact`: list, then create
/// or patch by [`stop_upsert`]. Upsert-by-name only — nothing else is
/// touched. Every failure is a warning naming the step, never a startup
/// failure.
async fn register_stop(http: &Client, app: Id<ApplicationMarker>) {
    let commands = format!("applications/{app}/commands");
    let existing = match bot_json(http, Method::Get, commands.clone(), None).await {
        Ok(existing) => existing,
        Err(error) => {
            tracing::warn!(
                %error,
                %app,
                "listing Discord application commands failed; /stop is not registered this startup"
            );
            return;
        }
    };
    let body = stop_command_body();
    match stop_upsert(&existing) {
        CompactUpsert::Current => {
            tracing::debug!(%app, "/stop is already registered with this shape");
        }
        CompactUpsert::Create => match bot_json(http, Method::Post, commands, Some(&body)).await {
            Ok(_) => tracing::info!(%app, "registered the /stop application command"),
            Err(error) => {
                tracing::warn!(%error, %app, "registering /stop failed")
            }
        },
        CompactUpsert::Update(id) => {
            let path = format!("{commands}/{id}");
            match bot_json(http, Method::Patch, path, Some(&body)).await {
                Ok(_) => tracing::info!(%app, %id, "updated the /stop application command"),
                Err(error) => tracing::warn!(%error, %app, %id, "updating /stop failed"),
            }
        }
    }
}

/// Answer an interaction within Discord's 3 seconds, then send what it says through the wire:
/// a click or a choice, a form's submission, or a form that would not open.
async fn interaction(
    wire: Arc<Wire>,
    http: Arc<Client>,
    seen: Arc<Mutex<Seen>>,
    typing: Arc<Typing>,
    forms: Option<PathBuf>,
    stored_forms: Option<Arc<dyn FormSource>>,
    admins: Arc<[String]>,
    interaction: Interaction,
) {
    let Some(channel) = interaction.channel.as_ref().map(|channel| channel.id) else {
        return;
    };
    let message = interaction.message.as_ref().map(|message| message.id);
    let text = match (&interaction.kind, &interaction.data) {
        (InteractionType::ApplicationCommand, Some(InteractionData::ApplicationCommand(data)))
            if data.name == COMPACT_COMMAND =>
        {
            // `/compact` never becomes an arrival: it compacts between turns
            // and answers in its own ephemeral reply (see `compact_command`).
            compact_command(&wire, &http, &admins, &interaction, channel, &data.options).await;
            return;
        }
        (InteractionType::ApplicationCommand, Some(InteractionData::ApplicationCommand(data)))
            if data.name == STOP_COMMAND =>
        {
            // `/stop` never becomes an arrival either: it cancels the
            // turn running in this channel and answers ephemerally
            // (see `stop_command`).
            stop_command(&wire, &http, &admins, &interaction, channel).await;
            return;
        }
        (InteractionType::MessageComponent, Some(InteractionData::MessageComponent(data))) => {
            let meant_for = interaction.message.as_ref().and_then(meant_for);
            let by = interaction.author_id();
            if !allowed(meant_for, by) && !admin(&admins, by) {
                refuse(&http, &interaction, "This one is not for you.").await;
                return;
            }
            let components = interaction
                .message
                .as_ref()
                .and_then(|message| serde_json::to_value(&message.components).ok())
                .unwrap_or_default();
            let click = clicked(&data.custom_id, &data.values, &components);
            match form_name(&data.custom_id) {
                Some(name) => {
                    match open(
                        &http,
                        &interaction,
                        stored_forms.as_ref(),
                        forms.as_deref(),
                        name,
                        &data.custom_id,
                    )
                    .await
                    {
                        // Opened: its submission is what wakes the bot.
                        Ok(()) => return,
                        Err(why) => {
                            acknowledge(&http, &interaction).await;
                            format!("{click}, and no form opened: {why}")
                        }
                    }
                }
                None => {
                    acknowledge(&http, &interaction).await;
                    click
                }
            }
        }
        (InteractionType::ModalSubmit, Some(InteractionData::ModalSubmit(data))) => {
            acknowledge(&http, &interaction).await;
            let components = serde_json::to_value(&data.components).unwrap_or_default();
            submitted(&data.custom_id, &components)
        }
        (kind, _) => {
            tracing::debug!(
                kind = kind.kind(),
                "a Discord interaction tsukuyomi does not handle"
            );
            return;
        }
    };
    let person = interaction
        .author_id()
        .map_or_else(|| "someone".to_string(), |user| format!("discord:@{user}"));
    let mut sent = incoming_text(&person, &text);
    sent.message_id = Some(match message {
        Some(message) => format!("#{channel}/{message}?interaction={}", interaction.id),
        None => format!("#{channel}?interaction={}", interaction.id),
    });
    deliver(wire, http, seen, Some(typing), channel, sent).await;
}

/// Whose components a message holds: the person it replies to, or anyone (`None`) when it
/// replies to nobody, to a bot, or to a message that is gone.
fn meant_for(message: &DiscordMessage) -> Option<Id<UserMarker>> {
    let asked = message.referenced_message.as_deref()?;
    (!asked.author.bot).then_some(asked.author.id)
}

/// Whether a click by `by` on components `meant_for` someone goes through.
fn allowed(meant_for: Option<Id<UserMarker>>, by: Option<Id<UserMarker>>) -> bool {
    meant_for.is_none() || meant_for == by
}

/// Whether `user` is one of `admins`: by person address, or by bare user id.
fn admin(admins: &[String], user: Option<Id<UserMarker>>) -> bool {
    let Some(user) = user else { return false };
    let (id, address) = (user.to_string(), format!("discord:@{user}"));
    admins.iter().any(|admin| *admin == id || *admin == address)
}

/// Tell someone, and only them, why their interaction gets no further: an
/// ephemeral refusal (`content`), and the bot is not woken — a click on
/// another person's components, a `/compact` by a non-admin, either way
/// nothing was asked of the agent worth weighing.
async fn refuse(http: &Client, interaction: &Interaction, content: &str) {
    tracing::info!(
        interaction = %interaction.id,
        by = ?interaction.author_id(),
        content,
        "an interaction was refused ephemerally"
    );
    // 4: CHANNEL_MESSAGE_WITH_SOURCE; flag 64: EPHEMERAL, seen only by the person who clicked.
    let body = json!({ "type": 4, "data": { "content": content, "flags": 64 } });
    if let Err(error) = respond(http, interaction, &body).await {
        tracing::warn!(%error, interaction = %interaction.id, "a refused interaction was not answered");
    }
}

/// Which manual compaction `/compact` asks for: `summary` turns the page
/// through a model call (the default when the choice is omitted); `soft`
/// runs the ephemeral soft pass — old tool results trimmed to markers until
/// the projection fits, no model call, nothing recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactMode {
    /// Summarize the older history and record the summary.
    Summary,
    /// Trim the old tool results to markers; no summary, no model call.
    Soft,
}

/// The mode `/compact`'s options ask for: the `mode` choice's value, with
/// omission meaning `summary`. Anything else — a value Discord's choices
/// would not normally let through, or a non-string riding that name — is an
/// `Err` naming what was asked for, and the caller refuses it ephemerally
/// rather than guessing a flavor the admin did not pick.
fn compact_mode(options: &[CommandDataOption]) -> Result<CompactMode, String> {
    let Some(option) = options
        .iter()
        .find(|option| option.name == COMPACT_MODE_OPTION)
    else {
        return Ok(CompactMode::Summary);
    };
    match &option.value {
        CommandOptionValue::String(value) => match value.as_str() {
            "summary" => Ok(CompactMode::Summary),
            "soft" => Ok(CompactMode::Soft),
            other => Err(other.to_string()),
        },
        _ => Err("a non-string value".to_string()),
    }
}

/// The wire context `/compact` compacts when `author` may ask: an admin's
/// channel (`[agent].admins`, by address or bare id), as the `#<channel>`
/// this wire names its contexts — a thread's own id, exactly as a message in
/// that thread arrives under it. `None` is a refusal, and the caller answers
/// it without asking the wire anything.
fn compact_target(
    admins: &[String],
    author: Option<Id<UserMarker>>,
    channel: Id<ChannelMarker>,
) -> Option<String> {
    admin(admins, author).then(|| format!("#{channel}"))
}

/// `/compact`'s first answer, deferred and ephemeral: 5 is
/// DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE, flag 64 is EPHEMERAL — the admin
/// sees Discord hold the reply, and only they see its outcome when
/// [`edit_original`] lands it. Sent before any compaction starts, inside
/// Discord's three seconds; the compaction itself may take far longer.
fn compact_deferral() -> Value {
    json!({ "type": 5, "data": { "flags": 64 } })
}

/// Run one `/compact`: gate by admin, defer ephemerally, compact the
/// channel's conversation through the wire by `mode`, and edit the outcome
/// into the deferred reply. No arrival reaches the hub through here: no
/// wake, no judge, no channel message, no typing sign — the recorded
/// summary or trims are the only store write, made by the driver.
async fn compact_command(
    wire: &Wire,
    http: &Client,
    admins: &[String],
    interaction: &Interaction,
    channel: Id<ChannelMarker>,
    options: &[CommandDataOption],
) {
    let Some(target) = compact_target(admins, interaction.author_id(), channel) else {
        refuse(http, interaction, "Only admins can compact conversations.").await;
        return;
    };
    let mode = match compact_mode(options) {
        Ok(mode) => mode,
        Err(other) => {
            let content = format!("Unknown compact mode `{other}`: use `summary` or `soft`.");
            refuse(http, interaction, &content).await;
            return;
        }
    };
    if let Err(error) = respond(http, interaction, &compact_deferral()).await {
        // Without the deferral there is no reply to edit the outcome into,
        // and the token Discord handed us is likely already dead: compacting
        // anyway would spend a summarization on an answer nobody can read.
        tracing::warn!(
            %error,
            interaction = %interaction.id,
            "a /compact could not be deferred, so nothing was compacted"
        );
        return;
    }
    let report = match mode {
        CompactMode::Summary => compact_and_report(wire, &target).await,
        CompactMode::Soft => soft_and_report(wire, &target).await,
    };
    edit_original(http, interaction, &report).await;
}

/// Run one `/stop`: gate by admin (the same gate as `/compact`), defer
/// ephemerally, cancel this channel's running turn through the wire, and
/// edit the outcome into the deferred reply. The cancel flags the turn
/// to stop at its next step boundary — a model or tool call already
/// running finishes first, bounded in a main turn by its 30-second tool
/// timeout and in a `task` wait by the wait's own cap. What the turn
/// already said stands; what it had not finished is abandoned with its
/// checkpoint cleared, so the next message here starts fresh rather
/// than resuming the stopped work. No arrival reaches the hub through
/// here: no wake, no judge, no channel message.
async fn stop_command(
    wire: &Wire,
    http: &Client,
    admins: &[String],
    interaction: &Interaction,
    channel: Id<ChannelMarker>,
) {
    let Some(target) = compact_target(admins, interaction.author_id(), channel) else {
        refuse(http, interaction, "Only admins can stop turns.").await;
        return;
    };
    if let Err(error) = respond(http, interaction, &compact_deferral()).await {
        tracing::warn!(
            %error,
            interaction = %interaction.id,
            "a /stop could not be deferred, so no cancel was sent"
        );
        return;
    }
    let report = match wire.cancel(&target).await {
        Ok(true) => "Stopped. The turn running in this channel was cancelled \u{2014} it stops at its \
                      next step, whatever it already said stands, and the next message here starts \
                      fresh."
            .to_string(),
        Ok(false) => "No turn is running in this channel right now.".to_string(),
        Err(error) => format!("Could not stop the turn: {error}"),
    };
    edit_original(http, interaction, &report).await;
}

/// Summary-compact `target` through the wire and say how it went.
async fn compact_and_report(wire: &Wire, target: &str) -> String {
    compact_report(&wire.compact(target).await)
}

/// Soft-compact `target` through the wire and say how it went.
async fn soft_and_report(wire: &Wire, target: &str) -> String {
    soft_report(&wire.compact_soft(target).await)
}

/// A summary compaction's outcome as the admin reads it in the deferred
/// reply: tokens before and after with the summary recorded, no span to fold,
/// or why not — busy and failed shared with [`soft_report`] through
/// [`refusal_report`].
fn compact_report(outcome: &Result<tsukuyomi_core::Compacted, CompactError>) -> String {
    match outcome {
        Ok(compacted) if compacted.summary.is_some() => format!(
            "Compacted this conversation: ~{} \u{2192} ~{} tokens. A summary of the earlier \
             conversation was recorded; the recent tail is unchanged.",
            compacted.before, compacted.after
        ),
        Ok(compacted) => format!(
            "Nothing to compact: this conversation has no span to fold into a summary \
             (~{} tokens).",
            compacted.before
        ),
        Err(error) => refusal_report(error),
    }
}

/// A soft compaction's outcome as the admin reads it: how many tool results
/// the pass trimmed and the projected tokens around them, or — honestly,
/// when none can be trimmed — that every result is recent, a failure or short.
fn soft_report(outcome: &Result<tsukuyomi_core::SoftCompacted, CompactError>) -> String {
    match outcome {
        Ok(soft) if soft.results > 0 => format!(
            "Trimmed {} old tool result{}: ~{} \u{2192} ~{} tokens. The next turn reads them \
             as markers while this conversation is over its budget; nothing was recorded \
             and no summary was made.",
            soft.results,
            if soft.results == 1 { "" } else { "s" },
            soft.before,
            soft.after
        ),
        Ok(soft) => format!(
            "Nothing to trim: no old tool result can be replaced (~{} tokens); every result \
             is recent, a failure, or already short.",
            soft.before
        ),
        Err(error) => refusal_report(error),
    }
}

/// The refusal both modes share, in the admin's words: busy is a turn in
/// flight to retry after; failed folded nothing away.
fn refusal_report(error: &CompactError) -> String {
    match error {
        CompactError::Busy(_) => {
            "A turn is in flight in this conversation, so it cannot be compacted across \
             it. Try again when it ends."
                .to_string()
        }
        CompactError::Failed(reason) => {
            format!("Compaction failed: {reason}. Nothing was folded away.")
        }
    }
}

/// Edit `content` into the interaction's deferred original response:
/// `PATCH …/webhooks/{application}/{token}/messages/@original`, answered
/// without the bot's token, which the interaction's own replaces. A failure
/// is a warning: the compaction already happened and stands in the store,
/// only its telling was lost.
async fn edit_original(http: &Client, interaction: &Interaction, content: &str) {
    let path = format!(
        "webhooks/{}/{}/messages/@original",
        interaction.application_id, interaction.token
    );
    let outcome = async {
        let request = RequestBuilder::raw(Method::Patch, path)
            .use_authorization_token(false)
            .json(&json!({ "content": content }))
            .build()?;
        http.request::<Value>(request).await?;
        Ok::<(), Error>(())
    }
    .await;
    if let Err(error) = outcome {
        tracing::warn!(
            %error,
            interaction = %interaction.id,
            "a /compact outcome could not be edited into its deferred reply"
        );
    }
}

/// Discord's first answer to an interaction: `body`, sent without the bot's token, which the
/// interaction's own token replaces.
async fn respond(http: &Client, interaction: &Interaction, body: &Value) -> Result<(), Error> {
    let path = format!(
        "interactions/{}/{}/callback",
        interaction.id, interaction.token
    );
    let request = RequestBuilder::raw(Method::Post, path)
        .use_authorization_token(false)
        .json(body)
        .build()?;
    http.request::<Value>(request).await?;
    Ok(())
}

/// "The message may change later": the person sees no error, and nothing changes yet.
async fn acknowledge(http: &Client, interaction: &Interaction) {
    // 6: DEFERRED_UPDATE_MESSAGE.
    if let Err(error) = respond(http, interaction, &json!({ "type": 6 })).await {
        tracing::warn!(%error, interaction = %interaction.id, "a Discord interaction was not acknowledged");
    }
}

/// Open the form `name` as the click's answer, or say why it did not open.
/// The form is resolved first (see [`resolve_form`]), then shaped
/// ([`modal`]): a stored row that is not a modal's data fails the same way
/// a bad folder file does, each naming its own source.
async fn open(
    http: &Client,
    interaction: &Interaction,
    stored_forms: Option<&Arc<dyn FormSource>>,
    forms: Option<&Path>,
    name: &str,
    custom_id: &str,
) -> Result<(), String> {
    let (text, source) = resolve_form(stored_forms, forms, name).await?;
    let modal = modal(&text, custom_id).map_err(|why| format!("{source}: {why}"))?;
    // 9: MODAL.
    respond(http, interaction, &json!({ "type": 9, "data": modal }))
        .await
        .map_err(|error| format!("Discord refused it: {error}"))
}

/// The form `name`'s modal text and where it came from, in precedence
/// order: the stored form when a source was handed in and holds one (a
/// runtime creation or edit — it wins), else the folder file
/// `forms/<name>.json`. A source that cannot be read is an error naming
/// the stored form, never a silent fall-back to the file: the file would
/// open a form the stored edit meant to replace, and say nothing.
async fn resolve_form(
    stored_forms: Option<&Arc<dyn FormSource>>,
    forms: Option<&Path>,
    name: &str,
) -> Result<(String, String), String> {
    if let Some(source) = stored_forms {
        match source.form(name).await {
            Ok(Some(text)) => return Ok((text, format!("the stored form `{name}`"))),
            Ok(None) => {}
            Err(error) => {
                return Err(format!(
                    "the stored form `{name}` could not be read: {error}"
                ));
            }
        }
    }
    let Some(forms) = forms else {
        return Err(match stored_forms {
            Some(_) => format!(
                "there is no stored form named `{name}`, and the bot has no folder, so it keeps no forms"
            ),
            None => "the bot has no folder and no stored forms, so it keeps no forms".to_string(),
        });
    };
    let path = forms.join(format!("{name}.json"));
    let text = std::fs::read_to_string(&path)
        .map_err(|error| format!("{} cannot be read: {error}", path.display()))?;
    Ok((text, path.display().to_string()))
}

/// The form a `form:<name>` or `form:<name>:<extra>` button opens, when the name is one a file
/// can have.
fn form_name(custom_id: &str) -> Option<&str> {
    let name = custom_id.strip_prefix("form:")?;
    let name = name.split_once(':').map_or(name, |(name, _)| name);
    let fine = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    (!name.is_empty() && name.bytes().all(fine)).then_some(name)
}

/// A stored form as the modal Discord opens: its `title` and `components`, with the click's
/// `custom_id` as its own, so the submission says which form, and which extra, it was.
fn modal(text: &str, custom_id: &str) -> Result<Value, String> {
    let mut form: Value =
        serde_json::from_str(text).map_err(|error| format!("not JSON: {error}"))?;
    let shaped = form.get("title").is_some_and(Value::is_string)
        && form.get("components").is_some_and(Value::is_array);
    if !shaped {
        return Err("not a Discord modal's data (a `title` and `components`)".into());
    }
    form["custom_id"] = Value::String(custom_id.to_string());
    Ok(form)
}

/// A click or a choice in words: the button's label from the message, or the values chosen.
fn clicked(custom_id: &str, values: &[String], components: &Value) -> String {
    if values.is_empty() {
        match find(components, custom_id)
            .and_then(|c| c.get("label"))
            .and_then(Value::as_str)
        {
            Some(label) => format!("clicked \"{label}\" ({custom_id})"),
            None => format!("clicked {custom_id}"),
        }
    } else {
        format!("chose {} in {custom_id}", values.join(", "))
    }
}

/// A form's submission in words: which form, then each field's `custom_id` and value.
fn submitted(custom_id: &str, components: &Value) -> String {
    let mut fields = Vec::new();
    collect(components, &mut fields);
    let fields: Vec<String> = fields
        .into_iter()
        .map(|(id, value)| format!("{id}: {value}"))
        .collect();
    format!("submitted the form {custom_id}:\n{}", fields.join("\n"))
}

/// The component with `custom_id`, anywhere in `components`.
fn find<'a>(components: &'a Value, custom_id: &str) -> Option<&'a Value> {
    match components {
        Value::Object(fields) => {
            if fields.get("custom_id").and_then(Value::as_str) == Some(custom_id) {
                return Some(components);
            }
            fields.values().find_map(|value| find(value, custom_id))
        }
        Value::Array(items) => items.iter().find_map(|item| find(item, custom_id)),
        _ => None,
    }
}

/// Every submitted value in `components`, with the `custom_id` of its field.
fn collect(components: &Value, into: &mut Vec<(String, String)>) {
    match components {
        Value::Object(fields) => {
            let id = fields.get("custom_id").and_then(Value::as_str);
            let value = match (fields.get("value"), fields.get("values")) {
                (Some(Value::String(value)), _) => Some(value.clone()),
                (Some(Value::Bool(value)), _) => Some(value.to_string()),
                (_, Some(Value::Array(values))) => Some(
                    values
                        .iter()
                        .map(|value| {
                            value
                                .as_str()
                                .map_or_else(|| value.to_string(), str::to_string)
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
                _ => None,
            };
            if let (Some(id), Some(value)) = (id, value) {
                into.push((id.to_string(), value));
                return;
            }
            for value in fields.values() {
                collect(value, into);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| collect(item, into)),
        _ => {}
    }
}

/// How long the bot's roles in a guild are taken as known before they are asked again.
const ROLES_KEPT: std::time::Duration = std::time::Duration::from_secs(600);

/// The bot's roles, per guild, as Discord last said them.
#[derive(Default)]
struct Roles(Mutex<HashMap<Id<GuildMarker>, Known>>);

/// When the bot's roles in a guild were read, and what they were.
type Known = (std::time::Instant, Vec<Id<RoleMarker>>);

impl Roles {
    /// Whether `message` mentions a role the bot `me` has in its guild. Asked of Discord only
    /// for a message that mentions a role, and kept for [`ROLES_KEPT`].
    async fn mentioned(&self, http: &Client, message: &DiscordMessage, me: Id<UserMarker>) -> bool {
        let Some(guild) = message.guild_id else {
            return false;
        };
        if message.mention_roles.is_empty() {
            return false;
        }
        let known = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&guild)
            .filter(|(at, _)| at.elapsed() < ROLES_KEPT)
            .map(|(_, roles)| roles.clone());
        let mine = match known {
            Some(mine) => mine,
            None => match http.guild_member(guild, me).await {
                Ok(response) => match response.model().await {
                    Ok(member) => {
                        self.0
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .insert(guild, (std::time::Instant::now(), member.roles.clone()));
                        member.roles
                    }
                    Err(error) => {
                        tracing::warn!(%guild, %error, "the bot's roles could not be read");
                        return false;
                    }
                },
                Err(error) => {
                    tracing::warn!(%guild, %error, "the bot's roles could not be asked for");
                    return false;
                }
            },
        };
        message.mention_roles.iter().any(|role| mine.contains(role))
    }
}

/// The newest message id seen in each channel, by snowflake: seeded from the
/// stored arrivals before the shard connects, advanced by every message,
/// live or backfilled. Discord delivers one channel's messages in snowflake
/// order, so an id at or below its channel's mark has been processed — a
/// gateway resume replay, or the overlap between the stored watermark and a
/// backfill, cannot fire twice.
#[derive(Default)]
struct HighWater(Mutex<HashMap<Id<ChannelMarker>, u64>>);

impl HighWater {
    /// Take `id` in `channel` if it is newer than anything seen there,
    /// advancing the mark; `false` when it is not.
    fn admit(&self, channel: Id<ChannelMarker>, id: u64) -> bool {
        let mut marks = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mark = marks.entry(channel).or_insert(0);
        if id <= *mark {
            false
        } else {
            *mark = id;
            true
        }
    }

    /// Every known place and its mark, by channel id: where a backfill of
    /// each starts.
    fn places(&self) -> Vec<(Id<ChannelMarker>, u64)> {
        let mut places: Vec<(Id<ChannelMarker>, u64)> = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(channel, mark)| (*channel, *mark))
            .collect();
        places.sort_by_key(|(channel, _)| channel.get());
        places
    }
}

/// A stored arrival as a backfill cursor: `(channel, snowflake)` from a
/// conversation `discord:#<channel>` and its message id
/// `discord:#<channel>/<snowflake>`, with or without this wire's
/// `discord:` namespace, and with an interaction's `?interaction=…` suffix
/// dropped. Anything else — another wire's conversation, a person, a
/// malformed id, a message naming a different channel than its
/// conversation — is `None`: no watermark, and that place is not backfilled.
fn watermark(context: &str, message_id: &str) -> Option<(u64, u64)> {
    fn digits(text: &str) -> Option<u64> {
        (!text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse().ok())
            .flatten()
    }
    let channel = digits(context.strip_prefix("discord:#")?)?;
    let message = message_id.split('?').next()?;
    let message = message.strip_prefix("discord:").unwrap_or(message);
    let (named, snowflake) = message.strip_prefix('#')?.split_once('/')?;
    if digits(named)? != channel {
        return None;
    }
    Some((channel, digits(snowflake)?))
}

/// The stored arrivals as starting marks, per channel: the newest id a
/// place stored, when its tables answered twice for one conversation.
fn watermarks(stored: &[(String, String)]) -> HashMap<Id<ChannelMarker>, u64> {
    let mut marks: HashMap<Id<ChannelMarker>, u64> = HashMap::new();
    for (context, message_id) in stored {
        if let Some((channel, snowflake)) = watermark(context, message_id) {
            let mark = marks.entry(Id::new(channel)).or_insert(0);
            *mark = (*mark).max(snowflake);
        }
    }
    marks
}

/// One REST GET with the bot's token, answered with Discord's JSON (see
/// [`Discord::rest`]): `null` for an empty answer. A history page carries
/// its cursor as a query in `path`, which no body verb would.
async fn get(http: &Client, path: String) -> Result<Value, Error> {
    let response = http
        .request::<Value>(RequestBuilder::raw(Method::Get, path).build()?)
        .await?;
    let answer = response.bytes().await?;
    if answer.is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_slice(&answer)?)
}

/// Whether another history page follows this one: a full page came back,
/// and pages remain under the cap.
fn backfill_more(page_len: usize, page: usize) -> bool {
    page_len >= BACKFILL_PAGE && page + 1 < BACKFILL_MAX_PAGES
}

/// Fill in, per known place, the messages that came while the gateway was
/// down. Each place starts after its mark; a channel Discord says has
/// nothing newer is skipped without paging, and one that cannot be read is
/// warned about once and skipped — the others still fill in. Delivered
/// oldest first, sequentially, through the same path as a live message, so
/// a place's order survives and its typing behaves as live addressed
/// messages' does.
#[allow(clippy::too_many_arguments)]
async fn backfill(
    http: Arc<Client>,
    wire: Arc<Wire>,
    seen: Arc<Mutex<Seen>>,
    typing: Arc<Typing>,
    roles: Arc<Roles>,
    images: Arc<dyn ImageFetcher>,
    names: Option<Arc<dyn NameSource>>,
    high_water: Arc<HighWater>,
    me: Id<UserMarker>,
    places: Vec<(Id<ChannelMarker>, u64)>,
) {
    let mut delivered = 0;
    for (channel, cursor) in places {
        match backfill_channel(
            &http,
            &wire,
            &seen,
            &typing,
            &roles,
            Arc::clone(&images),
            names.clone(),
            &high_water,
            me,
            channel,
            cursor,
        )
        .await
        {
            Ok(count) => delivered += count,
            Err(error) => {
                tracing::warn!(%error, %channel, "a Discord place could not be backfilled; skipped")
            }
        }
    }
    tracing::info!(delivered, "Discord backfill done");
}

/// One place's missed messages, oldest first. Discord answers newest
/// first, so each page is sorted before anything in it is delivered; the
/// cursor advances to the page's newest id, and a short page — or the cap
/// — ends it.
#[allow(clippy::too_many_arguments)]
async fn backfill_channel(
    http: &Arc<Client>,
    wire: &Arc<Wire>,
    seen: &Arc<Mutex<Seen>>,
    typing: &Arc<Typing>,
    roles: &Arc<Roles>,
    images: Arc<dyn ImageFetcher>,
    names: Option<Arc<dyn NameSource>>,
    high_water: &Arc<HighWater>,
    me: Id<UserMarker>,
    channel: Id<ChannelMarker>,
    cursor: u64,
) -> Result<usize, Error> {
    let info = get(http, format!("channels/{channel}")).await?;
    let last: Option<u64> = info
        .get("last_message_id")
        .and_then(Value::as_str)
        .and_then(|text| text.parse().ok());
    let Some(last) = last else {
        tracing::debug!(%channel, "Discord named no last message there; not backfilled");
        return Ok(0);
    };
    if last <= cursor {
        return Ok(0);
    }
    let mut delivered = 0;
    let mut after = cursor;
    for page in 0..BACKFILL_MAX_PAGES {
        let raw = get(
            http,
            format!("channels/{channel}/messages?after={after}&limit={BACKFILL_PAGE}"),
        )
        .await?;
        let Value::Array(items) = raw else {
            return Err(
                format!("Discord answered a history page that is not a page: {raw}").into(),
            );
        };
        let page_len = items.len();
        let mut messages: Vec<DiscordMessage> = Vec::with_capacity(page_len);
        for item in items {
            match serde_json::from_value(item) {
                Ok(message) => messages.push(message),
                Err(error) => {
                    tracing::warn!(%error, %channel, "a backfilled message could not be read; skipped")
                }
            };
        }
        messages.sort_by_key(|message| message.id.get());
        for message in &messages {
            if !high_water.admit(channel, message.id.get()) {
                continue;
            }
            let Some((parts, addressed)) = heard(message, me, images.as_ref()).await else {
                continue;
            };
            // A mention of a role the bot has is a mention of the bot, as live.
            let addressed = addressed || roles.mentioned(http, message, me).await;
            answer(
                Arc::clone(wire),
                Arc::clone(http),
                Arc::clone(seen),
                Arc::clone(typing),
                names.as_deref(),
                message,
                parts,
                format!("#{}/{}", message.channel_id, message.id),
                addressed,
            )
            .await;
            delivered += 1;
        }
        if page_len == 0 || messages.is_empty() {
            break;
        }
        after = messages
            .last()
            .map(|message| message.id.get())
            .unwrap_or(after);
        if !backfill_more(page_len, page) {
            if page_len >= BACKFILL_PAGE {
                tracing::warn!(%channel, "Discord backfill stopped at {BACKFILL_MAX_PAGES} pages; the rest of what was missed stays missed");
            }
            break;
        }
    }
    Ok(delivered)
}

/// Where an image attachment's bytes are got at ingestion: its signed Discord
/// CDN URL is fetched here, on the bot host, while it is still fresh, instead
/// of being handed to the provider to read at turn time — by when it may
/// already have expired (the 2026-12-14 prod shape: the model got the picture
/// once, then wasted tool steps on the dead URL herself). Only an image is
/// ever fetched (see [`heard`]); every other attachment rides as its URL.
/// The production impl is [`HttpImages`]; tests pin the fallback with a fake,
/// so no test touches the network.
#[async_trait]
trait ImageFetcher: Send + Sync + 'static {
    /// The bytes at `url`, bounded by the impl; `Err` says why inline bytes
    /// were not got, and the caller degrades to the URL part.
    async fn fetch_image(&self, url: &str) -> Result<Vec<u8>, String>;
}

/// [`ImageFetcher`] over reqwest: redirects followed, a download stopped the
/// moment it passes the inline bound ([`MAX_INLINE_FILE_BYTES`]) — a lying
/// `Content-Length` included — and a non-success answer or an empty body
/// refused rather than handed to the turn as a mislabelled picture.
struct HttpImages {
    client: reqwest::Client,
}

impl HttpImages {
    fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(IMAGE_FETCH_TIMEOUT)
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
        }
    }
}

#[async_trait]
impl ImageFetcher for HttpImages {
    async fn fetch_image(&self, url: &str) -> Result<Vec<u8>, String> {
        let mut response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| format!("fetching {url} failed: {error}"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("{url} answered HTTP {status}"));
        }
        if let Some(declared) = response.content_length()
            && declared > MAX_INLINE_FILE_BYTES as u64
        {
            return Err(format!(
                "{url} is {declared} bytes, over the {MAX_INLINE_FILE_BYTES} byte inline limit"
            ));
        }
        let mut bytes: Vec<u8> = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| format!("fetching {url} failed: {error}"))?
        {
            if bytes.len() + chunk.len() > MAX_INLINE_FILE_BYTES {
                return Err(format!(
                    "{url} passed the {MAX_INLINE_FILE_BYTES} byte inline limit while downloading"
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Err(format!("{url} answered with no bytes"));
        }
        Ok(bytes)
    }
}

/// Whether a resolved media type is an image's: `image/*`, parameters aside,
/// case aside — the same reading `crate::agent` gives a file part's type.
fn is_image(mime_type: Option<&str>) -> bool {
    mime_type.is_some_and(|mime| {
        mime.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
            .starts_with("image/")
    })
}

/// The file parts for one list of attachments, in order: an image's bytes are
/// fetched now (concurrently across the list, each bounded by
/// [`IMAGE_FETCH_TIMEOUT`]) and ride inline within [`MAX_INLINE_FILE_BYTES`],
/// degrading to its URL part with a warning on any failure, timeout, empty or
/// oversize answer; every other file is never fetched and rides as its URL
/// part by name. `heard` calls this for a message's own attachments and for
/// each forwarded snapshot's, so both are enriched alike.
async fn attachment_parts(
    attachments: &[DiscordAttachment],
    images: &dyn ImageFetcher,
) -> Vec<Part> {
    // Each attachment's resolved type, in order: Discord's `content_type`
    // when it gives one (a stated non-image wins over an image name, exactly
    // as the turn reads the part), else its filename's extension.
    let media_types: Vec<Option<String>> = attachments
        .iter()
        .map(|attachment| {
            attachment
                .content_type
                .clone()
                .or_else(|| extension_mime_type(&attachment.filename).map(str::to_string))
        })
        .collect();
    // The images among them, fetched concurrently: one slow attachment must
    // not serialize the rest, and every fetch is bounded by the timeout even
    // if the fetcher itself is slow to answer.
    let mut jobs: Vec<(usize, &str)> = Vec::new();
    for (index, attachment) in attachments.iter().enumerate() {
        if is_image(media_types[index].as_deref()) {
            jobs.push((index, attachment.url.as_str()));
        }
    }
    let mut fetched: Vec<Option<Result<Vec<u8>, String>>> = vec![None; attachments.len()];
    for (index, result) in futures::future::join_all(jobs.iter().map(|(index, url)| async move {
        let result = match tokio::time::timeout(IMAGE_FETCH_TIMEOUT, images.fetch_image(url)).await
        {
            Ok(result) => result,
            Err(_) => Err(format!(
                "fetching {url} timed out after {}s",
                IMAGE_FETCH_TIMEOUT.as_secs()
            )),
        };
        (*index, result)
    }))
    .await
    {
        fetched[index] = Some(result);
    }
    let mut parts = Vec::with_capacity(attachments.len());
    for ((attachment, mime_type), fetched) in attachments.iter().zip(&media_types).zip(fetched) {
        let uri_part = || {
            Part::file_uri(
                attachment.url.clone(),
                Some(attachment.filename.clone()),
                mime_type.clone(),
            )
        };
        let mut part = match fetched {
            Some(Ok(bytes)) if !bytes.is_empty() && bytes.len() <= MAX_INLINE_FILE_BYTES => {
                Part::file_bytes(Some(attachment.filename.clone()), mime_type.clone(), bytes)
            }
            Some(Ok(bytes)) => {
                tracing::warn!(
                    attachment = %attachment.filename,
                    bytes = bytes.len(),
                    limit = MAX_INLINE_FILE_BYTES,
                    "a Discord image attachment did not fit inline; its URL rides instead"
                );
                uri_part()
            }
            Some(Err(error)) => {
                tracing::warn!(
                    attachment = %attachment.filename,
                    error = %error,
                    "a Discord image attachment could not be fetched at ingestion; its URL rides instead"
                );
                uri_part()
            }
            None => uri_part(),
        };
        part.metadata.insert(
            "discord_attachment_id".to_string(),
            attachment.id.to_string().into(),
        );
        parts.push(part);
    }
    parts
}

/// `text` as a block quote: every line prefixed with `> `, a blank line kept
/// as a bare `>` so no trailing whitespace is emitted.
fn quoted(text: &str) -> String {
    text.lines()
        .map(|line| {
            if line.is_empty() {
                ">".to_string()
            } else {
                format!("> {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A referenced author's display name for a reply quote's first line: the global
/// name else the username, trimmed with whitespace collapsed to single spaces;
/// empty when neither says anything.
fn display_name(author: &User) -> String {
    let name = author.global_name.as_deref().unwrap_or(&author.name);
    name.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The words of the message a reply answers, block-quoted and attributed to its
/// author on the first line: its content (the bot's own mention dropped) and its
/// rich embeds after it, joined as a snapshot's words are; `String::new()` when
/// it says nothing. One level only — what it answered is not chased.
fn reply_quote(referenced: &DiscordMessage, me: &str) -> String {
    let content = without_mention(&referenced.content, me);
    let embeds = embed_text(&referenced.embeds);
    let text = match (content.is_empty(), embeds.is_empty()) {
        (true, true) => return String::new(),
        (true, false) => embeds,
        (false, true) => content,
        (false, false) => format!("{content}\n\n{embeds}"),
    };
    let display = display_name(&referenced.author);
    if display.is_empty() {
        return quoted(&text);
    }
    let mut lines = text.lines();
    let first = lines.next().unwrap_or_default();
    let mut quoted_text = format!("> {display}: {first}");
    for line in lines {
        quoted_text.push('\n');
        if line.is_empty() {
            quoted_text.push('>');
        } else {
            quoted_text.push_str(&format!("> {line}"));
        }
    }
    quoted_text
}

/// The words of a forwarded snapshot, block-quoted: its content (the bot's
/// own mention dropped) and its rich embeds after it, empty pieces dropped.
fn snapshot_text(snapshot: &MessageSnapshot, me: &str) -> String {
    let content = without_mention(&snapshot.message.content, me);
    let embeds = embed_text(&snapshot.message.embeds);
    let text = match (content.is_empty(), embeds.is_empty()) {
        (true, true) => return String::new(),
        (true, false) => embeds,
        (false, true) => content,
        (false, false) => format!("{content}\n\n{embeds}"),
    };
    quoted(&text)
}

/// What a person's message says, and whether it was meant for the bot; `None` for a bot's
/// message, or one that says nothing (no words, no embed words and no attachment).
///
/// The words are the text `addressed` keeps with the words of its rich embeds
/// after it ([`embed_text`]), so a message that is only an embed is heard too; a
/// reply's referenced message comes first in a block quote ([`reply_quote`]), a
/// forwarded message's snapshots follow in block quotes ([`snapshot_text`]). Whether
/// it was meant for the bot is still only DM or mention, never the embed, a reply's
/// quote or a forward.
/// Each attachment — the message's own, a referenced message's and each snapshot's
/// — carries its resolved
/// media type (Discord's `content_type`, or its filename's extension when Discord
/// gives none) and becomes a file part as [`attachment_parts`] describes: an image's
/// bytes are fetched now, through `images`, while its signed URL is fresh, and ride
/// inline within [`MAX_INLINE_FILE_BYTES`]; a fetch that fails, times out, answers
/// empty, or passes the bound degrades to the URL part with a warning naming the
/// attachment — the arrival itself never fails for a fetch. Every other file is
/// never fetched and is told to the turn by name at its URL, as before.
async fn heard(
    message: &DiscordMessage,
    me: Id<UserMarker>,
    images: &dyn ImageFetcher,
) -> Option<(Vec<Part>, bool)> {
    if message.author.bot {
        return None;
    }
    let direct = message.guild_id.is_none();
    let mentioned = message.mentions.iter().any(|mention| mention.id == me);
    let mut parts = Vec::new();
    let mut is_addressed = direct || mentioned;
    let me = me.to_string();
    let mut text = addressed(&message.content, message.author.bot, direct, mentioned, &me).map(
        |(text, was_addressed)| {
            is_addressed = was_addressed;
            text
        },
    );
    let embeds = embed_text(&message.embeds);
    if !embeds.is_empty() {
        text = Some(match text {
            Some(text) => format!("{text}\n\n{embeds}"),
            None => embeds,
        });
    }
    // A reply's referenced message is heard before the reply's own words,
    // quoted and attributed, so the reader can tell what was answered; a
    // forward's snapshots are heard after them instead.
    let is_reply = message
        .reference
        .as_ref()
        .is_none_or(|reference| reference.kind == MessageReferenceType::Default);
    let reply = is_reply
        .then(|| message.referenced_message.as_deref())
        .flatten()
        .map(|referenced| reply_quote(referenced, &me))
        .filter(|text| !text.is_empty());
    let forwarded: Vec<String> = message
        .message_snapshots
        .iter()
        .map(|snapshot| snapshot_text(snapshot, &me))
        .filter(|text| !text.is_empty())
        .collect();
    let mut pieces: Vec<String> = Vec::new();
    if let Some(reply) = reply {
        pieces.push(reply);
    }
    if let Some(text) = text {
        pieces.push(text);
    }
    if !forwarded.is_empty() {
        pieces.push(forwarded.join("\n\n"));
    }
    if !pieces.is_empty() {
        parts.push(Part::text(pieces.join("\n\n")));
    }
    parts.extend(attachment_parts(&message.attachments, images).await);
    if is_reply && let Some(referenced) = message.referenced_message.as_deref() {
        parts.extend(attachment_parts(&referenced.attachments, images).await);
    }
    for snapshot in &message.message_snapshots {
        parts.extend(attachment_parts(&snapshot.message.attachments, images).await);
    }
    (!parts.is_empty()).then_some((parts, is_addressed))
}

/// The words of a message's rich embeds, said as pots' adapter says them: each rich embed's
/// title, its description and each field as `name: value`, every piece separated by a blank
/// line, empty pieces dropped. Embeds of other kinds (image, video, link…) carry no words of
/// their own here, and no cap beyond Discord's own embed limits is imposed.
fn embed_text(embeds: &[Embed]) -> String {
    let mut pieces: Vec<String> = Vec::new();
    for embed in embeds.iter().filter(|embed| embed.kind == "rich") {
        if let Some(title) = &embed.title {
            pieces.push(title.clone());
        }
        if let Some(description) = &embed.description {
            pieces.push(description.clone());
        }
        for field in &embed.fields {
            pieces.push(format!("{}: {}", field.name, field.value));
        }
    }
    pieces.retain(|piece| !piece.is_empty());
    pieces.join("\n\n")
}

/// The arrival id of a message's preview: its own, so its verdict is never the create's or an
/// edit's.
fn preview_id(message: &DiscordMessage) -> String {
    format!("#{}/{}", message.channel_id, message.id) + ":preview"
}

/// What a `MESSAGE_UPDATE` is, as an arrival; the updates that are neither never get here.
enum Updated {
    /// A person edited their message: to be heard exactly as a create is, under the edit's
    /// own id. The hearing itself (image attachments fetched included) happens in the
    /// spawned task that runs it, as a create's does — this classification only decides
    /// that the edit is let through, once, under its id.
    Edit { message_id: String },
    /// Nobody edited anything — a link preview arrived (or a pin): only the embed text,
    /// overheard whatever the original message's addressed state was.
    Preview {
        parts: Vec<Part>,
        message_id: String,
    },
}

/// Classify one message update, letting each edit and each message's one preview through
/// once: `seen` is the bounded set of update arrival ids already let through (an edit's id
/// keyed by its edit time in microseconds, a preview's by its message), so Discord resending
/// an update — or a preview update keeping an earlier edit's time — is not a second arrival.
///
/// `None` for a bot's update (the same rule as a bot's create), and for an update that is
/// neither an edit nor carries embed words (a pin, a flag flip). An edit that says nothing
/// once heard is let through here and dropped by that hearing, as a create that says
/// nothing is. A preview never reads the content, so whatever an update did not carry cannot
/// be repeated; an edit is heard for whatever fields it did carry (embeds alone, if that is
/// all it carried). A payload too partial for twilight's `Message` (a pin update's id and
/// channel only) never reaches here at all, which is the same ignoring by another road.
fn updated_arrival(message: &DiscordMessage, seen: &mut Seen) -> Option<Updated> {
    if message.author.bot {
        return None;
    }
    if let Some(edited) = message.edited_timestamp {
        let message_id = format!(
            "#{}/{}@{}",
            message.channel_id,
            message.id,
            edited.as_micros()
        );
        if !seen.first(&message_id) {
            return None;
        }
        // The edit already carries the embed words heard with it; a preview repeating them
        // afterwards would say them twice.
        if !embed_text(&message.embeds).is_empty() {
            let _ = seen.first(&preview_id(message));
        }
        return Some(Updated::Edit { message_id });
    }
    let embeds = embed_text(&message.embeds);
    if embeds.is_empty() {
        return None;
    }
    let message_id = preview_id(message);
    if !seen.first(&message_id) {
        return None;
    }
    Some(Updated::Preview {
        parts: vec![Part::text(embeds)],
        message_id,
    })
}

/// `content` without a mention of `me` (either form), trimmed.
fn without_mention(content: &str, me: &str) -> String {
    content
        .replace(&format!("<@{me}>"), "")
        .replace(&format!("<@!{me}>"), "")
        .trim()
        .to_string()
}

/// The cheap rules, on plain values: a bot is never heard; a DM and a mention of `me` are
/// meant for the bot, and the mention itself is not part of what was said; anything else in
/// a channel is overheard, for the judge.
fn addressed(
    content: &str,
    from_a_bot: bool,
    direct: bool,
    mentioned: bool,
    me: &str,
) -> Option<(String, bool)> {
    if from_a_bot {
        return None;
    }
    let text = without_mention(content, me);
    (!text.is_empty()).then(|| (text, direct || mentioned))
}

/// `text` in pieces of at most `limit` characters, broken at a line when one is in reach.
fn chunks(text: &str, limit: usize) -> Vec<String> {
    let mut pieces = Vec::new();
    let mut rest = text.trim();
    while !rest.is_empty() {
        let Some((cut, _)) = rest.char_indices().nth(limit) else {
            pieces.push(rest.to_string());
            break;
        };
        let split = rest[..cut].rfind('\n').filter(|&at| at > 0).unwrap_or(cut);
        let piece = rest[..split].trim_end();
        if !piece.is_empty() {
            pieces.push(piece.to_string());
        }
        rest = rest[split..].trim_start();
    }
    pieces
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn components_on_a_reply_are_for_the_person_replied_to() {
        let asker = Some(Id::new(1));
        let other = Some(Id::new(2));
        assert!(allowed(asker, asker));
        assert!(!allowed(asker, other));
        assert!(!allowed(asker, None));
        assert!(
            allowed(None, other),
            "a message that replies to nobody is anyone's"
        );
    }

    #[test]
    fn an_admin_is_named_by_address_or_by_bare_id() {
        let admins = ["discord:@7".to_string(), "8".to_string()];
        assert!(admin(&admins, Some(Id::new(7))));
        assert!(admin(&admins, Some(Id::new(8))));
        assert!(!admin(&admins, Some(Id::new(9))));
        assert!(!admin(&admins, None));
        assert!(!admin(&["discord:@".to_string()], Some(Id::new(7))));
    }

    /// `/compact`'s gate: an admin compacts the channel's own conversation
    /// (`#<channel>` — a thread's id is its own channel's, as its messages
    /// arrive under), and anyone else gets no target at all, which is the
    /// refusal path: `compact_command` answers it ephemerally without ever
    /// asking the wire.
    #[test]
    fn only_an_admin_gets_a_compact_target_in_their_channel() {
        let admins = ["discord:@7".to_string(), "8".to_string()];
        let channel = Id::new(123);
        assert_eq!(
            compact_target(&admins, Some(Id::new(7)), channel),
            Some("#123".to_string())
        );
        assert_eq!(
            compact_target(&admins, Some(Id::new(8)), channel),
            Some("#123".to_string())
        );
        assert_eq!(compact_target(&admins, Some(Id::new(9)), channel), None);
        assert_eq!(compact_target(&admins, None, channel), None);
        assert_eq!(compact_target(&[], Some(Id::new(7)), channel), None);
    }

    /// The `mode` choice: omitted is `summary`, the two named flavors map,
    /// and anything else is refused by name rather than guessed at.
    #[test]
    fn the_mode_choice_defaults_to_summary_and_names_the_unknown() {
        let option = |value: &str| CommandDataOption {
            name: COMPACT_MODE_OPTION.to_string(),
            value: CommandOptionValue::String(value.to_string()),
        };
        assert_eq!(compact_mode(&[]), Ok(CompactMode::Summary));
        assert_eq!(compact_mode(&[option("summary")]), Ok(CompactMode::Summary));
        assert_eq!(compact_mode(&[option("soft")]), Ok(CompactMode::Soft));
        assert_eq!(compact_mode(&[option("bogus")]), Err("bogus".to_string()));
        let other = CommandDataOption {
            name: "unrelated".to_string(),
            value: CommandOptionValue::String("soft".to_string()),
        };
        assert_eq!(compact_mode(&[other]), Ok(CompactMode::Summary));
    }

    /// Every outcome a `/compact` can report, in the words the admin reads:
    /// tokens before and after with the summary recorded, nothing to fold,
    /// trimmed counts for soft, honest nothing-to-trim when it already fits,
    /// and the shared busy/failed refusals.
    #[test]
    fn compact_reports_say_what_happened() {
        use tsukuyomi_core::{Compacted, SoftCompacted, Summary};
        let folded = |before: u64, after: u64| Compacted {
            summary: Some(Summary {
                text: "folded".to_string(),
                from: 0,
                through: 1,
                before,
                after,
            }),
            before,
            after,
            usage: Default::default(),
        };
        let nothing = |tokens: u64| Compacted {
            summary: None,
            before: tokens,
            after: tokens,
            usage: Default::default(),
        };
        let report = compact_report(&Ok(folded(150_000, 30_000)));
        assert!(report.contains("150000"), "{report}");
        assert!(report.contains("30000"), "{report}");
        assert!(report.contains("summary"), "{report}");
        let report = compact_report(&Ok(nothing(12_000)));
        assert!(report.contains("Nothing to compact"), "{report}");
        assert!(report.contains("12000"), "{report}");
        let report = soft_report(&Ok(SoftCompacted {
            results: 4,
            before: 90_000,
            after: 41_000,
        }));
        assert!(report.contains("Trimmed 4"), "{report}");
        assert!(report.contains("90000"), "{report}");
        assert!(report.contains("41000"), "{report}");
        let report = soft_report(&Ok(SoftCompacted {
            results: 0,
            before: 9_000,
            after: 9_000,
        }));
        assert!(report.contains("Nothing to trim"), "{report}");
        assert!(report.contains("no old tool result"), "{report}");
        let busy = compact_report(&Err(CompactError::Busy("in flight".to_string())));
        assert!(busy.contains("in flight"), "{busy}");
        assert!(busy.contains("when it ends"), "{busy}");
        let failed = soft_report(&Err(CompactError::Failed("boom".to_string())));
        assert!(failed.contains("boom"), "{failed}");
        assert!(failed.contains("Nothing was folded away"), "{failed}");
    }

    /// The deferral is Discord's type 5 with the ephemeral flag — the shape
    /// that buys the compaction its time and keeps the outcome private.
    #[test]
    fn the_compact_deferral_is_deferred_and_ephemeral() {
        let deferral = compact_deferral();
        assert_eq!(deferral["type"], 5);
        assert_eq!(deferral["data"]["flags"], 64);
    }

    /// Summary-compacting through the wire asks for exactly the channel's
    /// namespaced context — `discord:#123` for target `#123` — and reports
    /// the outcome the wire answered.
    #[tokio::test]
    async fn a_summary_compact_asks_the_wire_for_the_channel_context() {
        use tsukuyomi_core::{Compacted, Summary};

        let mut inbox = crate::channels::MockInbox::new();
        inbox
            .expect_compact()
            .with(mockall::predicate::eq(ContextId::new("discord:#123")))
            .return_once(|_| {
                Ok(Compacted {
                    summary: Some(Summary {
                        text: "folded".to_string(),
                        from: 0,
                        through: 3,
                        before: 500,
                        after: 120,
                    }),
                    before: 500,
                    after: 120,
                    usage: Default::default(),
                })
            });
        let wire = Wire::open(Arc::new(inbox), "discord");
        let report = compact_and_report(&wire, "#123").await;
        assert!(report.contains("500"), "{report}");
        assert!(report.contains("120"), "{report}");
    }

    /// Soft-compacting through the wire asks for the same channel context
    /// and reports the trim the pass answered.
    #[tokio::test]
    async fn a_soft_compact_asks_the_wire_for_the_channel_context() {
        use tsukuyomi_core::SoftCompacted;

        let mut inbox = crate::channels::MockInbox::new();
        inbox
            .expect_compact_soft()
            .with(mockall::predicate::eq(ContextId::new("discord:#123")))
            .return_once(|_| {
                Ok(SoftCompacted {
                    results: 2,
                    before: 800,
                    after: 300,
                })
            });
        let wire = Wire::open(Arc::new(inbox), "discord");
        let report = soft_and_report(&wire, "#123").await;
        assert!(report.contains("Trimmed 2"), "{report}");
        assert!(report.contains("800"), "{report}");
        assert!(report.contains("300"), "{report}");
    }

    /// Registration is upsert-by-name: absent (or an unshapeable answer)
    /// creates, our row drifted in description or options updates under its
    /// own id, our row matching the wanted shape is left alone — Discord's
    /// extra fields neither here nor there — and other commands are never
    /// the decision's business.
    #[test]
    fn compact_registration_creates_updates_or_leaves_commands_alone() {
        assert_eq!(
            compact_upsert(&json!([{ "name": "deploy", "id": "5", "type": 1 }])),
            CompactUpsert::Create
        );
        assert_eq!(compact_upsert(&json!([])), CompactUpsert::Create);
        assert_eq!(
            compact_upsert(&json!({ "code": 0, "message": "nope" })),
            CompactUpsert::Create
        );
        let wanted = compact_command_body();
        assert!(
            wanted["options"][0]["description"]
                .as_str()
                .is_some_and(|d| d.chars().count() <= 100),
            "Discord caps an option's description at 100 characters"
        );
        // Identical, under Discord's own extra fields.
        let mut current = wanted.clone();
        current["id"] = json!("99");
        current["application_id"] = json!("42");
        current["version"] = json!("7");
        assert_eq!(compact_upsert(&json!([current])), CompactUpsert::Current);
        // Drifted description: patch ours, by our id.
        let mut drifted = wanted.clone();
        drifted["description"] = json!("Compact!");
        drifted["id"] = json!("99");
        assert_eq!(
            compact_upsert(&json!([drifted])),
            CompactUpsert::Update("99".to_string())
        );
        // Registered before the mode option existed: no options field is a
        // different shape, and updates rather than leaving the old row.
        let mut bare = wanted.clone();
        bare.as_object_mut().expect("an object").remove("options");
        bare["id"] = json!("7");
        assert_eq!(
            compact_upsert(&json!([bare])),
            CompactUpsert::Update("7".to_string())
        );
    }

    /// `/stop` registration follows the same upsert-by-name rule: absent
    /// creates, ours matching the wanted shape is left alone, ours
    /// drifted updates under its own id — and `/compact`'s row is not
    /// `/stop`'s business.
    #[test]
    fn stop_registration_creates_updates_or_leaves_the_command_alone() {
        assert_eq!(stop_upsert(&json!([])), CompactUpsert::Create);
        assert_eq!(
            stop_upsert(&json!([{ "name": "compact", "id": "5", "type": 1 }])),
            CompactUpsert::Create
        );
        let wanted = stop_command_body();
        let mut current = wanted.clone();
        current["id"] = json!("11");
        current["version"] = json!("3");
        assert_eq!(stop_upsert(&json!([current])), CompactUpsert::Current);
        let mut drifted = wanted.clone();
        drifted["description"] = json!("Halt!");
        drifted["id"] = json!("11");
        assert_eq!(
            stop_upsert(&json!([drifted])),
            CompactUpsert::Update("11".to_string())
        );
    }

    #[test]
    fn a_form_button_names_a_form_a_file_can_have() {
        assert_eq!(form_name("form:bug-report"), Some("bug-report"));
        assert_eq!(form_name("form:bug_report:42"), Some("bug_report"));
        for wrong in [
            "deploy:prod",
            "form:",
            "form:../secrets",
            "form:a/b",
            "form::x",
        ] {
            assert_eq!(form_name(wrong), None, "{wrong}");
        }
    }

    /// A form source holding one form's text, and one holding nothing: the
    /// two answers a stored-forms seam gives a click.
    struct Holds(String);

    #[async_trait]
    impl FormSource for Holds {
        async fn form(&self, _name: &str) -> Result<Option<String>, Error> {
            Ok(Some(self.0.clone()))
        }
    }

    struct HoldsNothing;

    #[async_trait]
    impl FormSource for HoldsNothing {
        async fn form(&self, _name: &str) -> Result<Option<String>, Error> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn a_stored_form_overrides_the_folder_file_of_the_same_name() {
        // The folder file, as shipped.
        let folder =
            std::env::temp_dir().join(format!("tsukuyomi-form-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).expect("the test folder");
        std::fs::write(
            folder.join("bug.json"),
            r#"{"title": "From the folder", "components": []}"#,
        )
        .expect("the folder form");

        // Stored wins over the file of the same name, and names its source.
        let stored: Arc<dyn FormSource> = Arc::new(Holds(
            r#"{"title": "From the store", "components": []}"#.to_string(),
        ));
        let (text, source) = resolve_form(Some(&stored), Some(&folder), "bug")
            .await
            .expect("the stored form");
        assert!(text.contains("From the store"), "{text}");
        assert_eq!(source, "the stored form `bug`");

        // No stored form of the name: the folder file is the fallback.
        let empty: Arc<dyn FormSource> = Arc::new(HoldsNothing);
        let (text, source) = resolve_form(Some(&empty), Some(&folder), "bug")
            .await
            .expect("the folder form");
        assert!(text.contains("From the folder"), "{text}");
        assert!(source.ends_with("bug.json"), "{source}");

        // Neither source nor folder: said honestly, with no folder to blame.
        let error = resolve_form(Some(&empty), None, "bug")
            .await
            .expect_err("no form anywhere");
        assert!(error.contains("no stored form named `bug`"), "{error}");
        let error = resolve_form(None, None, "bug")
            .await
            .expect_err("no form anywhere");
        assert!(error.contains("no folder and no stored forms"), "{error}");

        let _ = std::fs::remove_dir_all(&folder);
    }

    #[test]
    fn a_stored_form_opens_with_the_clicks_custom_id() {
        let form = r#"{"title": "Report a bug", "components": []}"#;
        let opened = modal(form, "form:bug:7").unwrap();
        assert_eq!(opened["custom_id"], "form:bug:7");
        assert_eq!(opened["title"], "Report a bug");
        assert!(
            modal(r#"{"components": []}"#, "form:bug").is_err(),
            "no title"
        );
        assert!(modal("not json", "form:bug").is_err());
    }

    #[test]
    fn a_click_is_said_with_its_label_and_a_choice_with_its_values() {
        let components = json!([{ "type": 1, "components": [
            { "type": 2, "style": 1, "label": "Test", "custom_id": "deploy:test" },
            { "type": 2, "style": 4, "label": "Production", "custom_id": "deploy:prod" }
        ] }]);
        assert_eq!(
            clicked("deploy:prod", &[], &components),
            "clicked \"Production\" (deploy:prod)"
        );
        assert_eq!(clicked("gone", &[], &components), "clicked gone");
        let chosen = ["low".to_string(), "high".to_string()];
        assert_eq!(
            clicked("severity", &chosen, &components),
            "chose low, high in severity"
        );
    }

    #[test]
    fn a_submission_is_said_field_by_field_in_rows_and_labels() {
        let components = json!([
            { "type": 1, "components": [{ "type": 4, "custom_id": "summary", "value": "it broke" }] },
            { "type": 18, "component": { "type": 3, "custom_id": "severity", "values": ["High"] } }
        ]);
        assert_eq!(
            submitted("form:bug:7", &components),
            "submitted the form form:bug:7:\nsummary: it broke\nseverity: High"
        );
    }

    #[test]
    fn only_a_dm_or_a_mention_is_addressed_and_the_mention_is_dropped() {
        assert_eq!(
            addressed("hi", false, true, false, "1"),
            Some(("hi".into(), true))
        );
        assert_eq!(
            addressed("<@1> hi there", false, false, true, "1"),
            Some(("hi there".into(), true))
        );
        assert_eq!(
            addressed("<@!1>hi", false, false, true, "1"),
            Some(("hi".into(), true))
        );
        assert_eq!(
            addressed("hi", false, false, false, "1"),
            Some(("hi".into(), false)),
            "chatter is overheard, for the judge"
        );
        assert_eq!(addressed("hi", true, true, true, "1"), None, "a bot");
        assert_eq!(
            addressed("<@1>", false, false, true, "1"),
            None,
            "nothing said"
        );
    }

    #[test]
    fn a_call_is_a_verb_and_a_path_with_the_query_from_params_when_there_is_no_body() {
        let none = Value::Null;
        let (verb, path) = route("POST /channels/1/threads", &none).unwrap();
        assert!(matches!(verb, Method::Post));
        assert_eq!(path, "channels/1/threads");
        let query = serde_json::json!({ "limit": 5, "before": "9" });
        let (verb, path) = route("GET /channels/1/messages", &query).unwrap();
        assert!(matches!(verb, Method::Get));
        let (route_path, sent) = path.split_once('?').expect("a query");
        assert_eq!(route_path, "channels/1/messages");
        let mut pairs: Vec<&str> = sent.split('&').collect();
        pairs.sort_unstable();
        assert_eq!(pairs, ["before=9", "limit=5"]);
        let (_, path) = route("PATCH /channels/1", &query).unwrap();
        assert_eq!(
            path, "channels/1",
            "a body verb sends params as JSON, not a query"
        );
        for wrong in ["get /x", "POST channels/1", "POST /", "FETCH /x", "POST"] {
            assert!(route(wrong, &none).is_err(), "{wrong}");
        }
    }

    #[test]
    fn an_address_is_a_place_a_message_in_one_or_a_person() {
        let place = |channel: &str, message: Option<&str>| Target::Place {
            channel: channel.into(),
            message: message.map(Into::into),
        };
        assert_eq!(target("#1").unwrap(), place("1", None));
        assert_eq!(target("#1/2").unwrap(), place("1", Some("2")));
        assert_eq!(
            target("#1/7/2").unwrap(),
            place("7", Some("2")),
            "in a thread"
        );
        assert_eq!(target("@5").unwrap(), Target::Person("5".into()));
        assert_eq!(
            target("#1/2?interaction=9").unwrap(),
            place("1", Some("2")),
            "a click points at its message"
        );
        for wrong in ["1", "#", "#a", "#1/", "@", "@x", "#1/2/3/4"] {
            assert!(target(wrong).is_err(), "{wrong}");
        }
    }

    /// The wake hook's channel: a channel context is its channel, a thread
    /// context the thread's (Discord makes a thread a channel), and anything
    /// that is not a Discord place — another surface, a person, garbage —
    /// shows no sign rather than panicking.
    #[test]
    fn a_wake_context_names_its_channel_or_no_channel() {
        assert_eq!(
            wake_channel("discord:#123"),
            Some(Id::new(123)),
            "a channel context"
        );
        assert_eq!(
            wake_channel("discord:#123/456"),
            Some(Id::new(123)),
            "an address in a channel names the channel"
        );
        assert_eq!(
            wake_channel("discord:#123/456/789"),
            Some(Id::new(456)),
            "in a thread, the thread is the channel"
        );
        for wrong in [
            "terminal:kaguya",
            "discord:@123",
            "discord:#abc",
            "discord:",
            "garbage",
            "",
        ] {
            assert_eq!(wake_channel(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn an_address_in_brackets_is_a_mention_and_a_custom_emoji_is_its_name_and_id() {
        assert_eq!(
            outgoing("hi <discord:@5> and <@discord:@6> in <discord:#7>"),
            "hi <@5> and <@6> in <#7>"
        );
        assert_eq!(reaction("👀"), "👀");
        assert_eq!(reaction("<:blob:12>"), "blob:12");
        assert_eq!(reaction("<a:spin:13>"), "spin:13");
        assert_eq!(reaction("blob:12"), "blob:12");
    }

    #[test]
    fn a_long_answer_is_split_under_the_limit_at_a_line_when_it_can_be() {
        assert_eq!(chunks("short", 10), vec!["short"]);
        assert_eq!(chunks("aaaa\nbbbbbb", 8), vec!["aaaa", "bbbbbb"]);
        assert_eq!(chunks("abcdefghij", 4), vec!["abcd", "efgh", "ij"]);
        let wide = "é".repeat(5);
        assert!(
            chunks(&wide, 2)
                .iter()
                .all(|piece| piece.chars().count() <= 2)
        );
    }

    #[test]
    fn a_stored_arrival_is_a_watermark_only_when_it_agrees_with_its_place() {
        assert_eq!(watermark("discord:#5", "discord:#5/999"), Some((5, 999)));
        assert_eq!(
            watermark("discord:#5", "#5/999"),
            Some((5, 999)),
            "the bare platform id, as the wire names it before namespacing"
        );
        assert_eq!(
            watermark("discord:#5", "discord:#5/999?interaction=7"),
            Some((5, 999)),
            "an interaction suffix is not part of the message"
        );
        for (context, message) in [
            ("discord:#5", "discord:#6/999"),
            ("discord:#5", "discord:#5/"),
            ("discord:#5", "discord:#5/x"),
            ("discord:#", "discord:#5/999"),
            ("discord:#x", "discord:#5/999"),
            ("discord:@5", "discord:@5/999"),
            ("telegram:#5", "telegram:#5/999"),
            ("discord:#5", "999"),
        ] {
            assert_eq!(watermark(context, message), None, "{context} {message}");
        }
        // Two tables answering for one place: the newest id is the mark.
        let marks = watermarks(&[
            ("discord:#5".into(), "discord:#5/10".into()),
            ("discord:#5".into(), "discord:#5/9".into()),
            ("discord:#6".into(), "discord:#6/3".into()),
            ("telegram:#7".into(), "telegram:#7/1".into()),
        ]);
        assert_eq!(marks.get(&Id::new(5)), Some(&10));
        assert_eq!(marks.get(&Id::new(6)), Some(&3));
        assert_eq!(marks.len(), 2);
    }

    #[test]
    fn a_message_at_or_below_the_high_water_mark_is_not_processed_twice() {
        let marks = HighWater(Mutex::new(HashMap::from([(Id::new(1), 100)])));
        assert!(
            !marks.admit(Id::new(1), 100),
            "a redelivery of the mark itself"
        );
        assert!(
            !marks.admit(Id::new(1), 99),
            "an out-of-order older message"
        );
        assert!(marks.admit(Id::new(1), 101), "the next message");
        assert!(!marks.admit(Id::new(1), 101), "its redelivery");
        assert!(
            marks.admit(Id::new(2), 1),
            "another channel has its own mark"
        );
    }

    #[test]
    fn backfill_pages_until_a_short_page_or_the_cap() {
        assert!(backfill_more(BACKFILL_PAGE, 0));
        assert!(
            !backfill_more(BACKFILL_PAGE - 1, 0),
            "a short page is the end"
        );
        assert!(!backfill_more(0, 0));
        assert!(backfill_more(BACKFILL_PAGE, BACKFILL_MAX_PAGES - 2));
        assert!(
            !backfill_more(BACKFILL_PAGE, BACKFILL_MAX_PAGES - 1),
            "the last page is fetched, then the cap stops"
        );
    }

    /// The one conversion that must not silently lose a file: inline bytes
    /// become the attachment, a URI rides as its link, data as its JSON, and
    /// bytes over Discord's limit are named in the text instead of attached.
    #[test]
    fn parts_render_inline_files_as_attachments_and_the_rest_as_text() {
        let oversize = MAX_ATTACHMENT_BYTES + 1;
        let parts = vec![
            Part::text("look"),
            Part::file_bytes(
                Some("dir/hello.txt".into()),
                Some("text/plain".into()),
                b"hi".to_vec(),
            ),
            Part::file_uri(
                "https://example.invalid/x.png",
                Some("x.png".into()),
                Some("image/png".into()),
            ),
            Part::data(json!({ "k": 1 })),
            Part::file_bytes(Some("big.bin".into()), None, vec![0u8; oversize]),
        ];
        let rendered = render_parts(&parts);
        assert_eq!(rendered.attachments.len(), 1);
        assert_eq!(rendered.attachments[0].filename, "hello.txt");
        assert_eq!(rendered.attachments[0].file, b"hi".to_vec());
        assert_eq!(
            rendered.content,
            format!(
                "look\n[file: x.png (image/png) https://example.invalid/x.png]\n{{\"k\":1}}\n[file: big.bin is {oversize} bytes, over the 25 MiB Discord attachment limit; not attached]"
            )
        );
    }

    /// One embed, rich or not, with the words a test cares about.
    fn embed(
        kind: &str,
        title: Option<&str>,
        description: Option<&str>,
        fields: &[(&str, &str)],
    ) -> Embed {
        use twilight_model::channel::message::embed::EmbedField;
        Embed {
            author: None,
            color: None,
            description: description.map(Into::into),
            fields: fields
                .iter()
                .map(|(name, value)| EmbedField {
                    inline: false,
                    name: (*name).into(),
                    value: (*value).into(),
                })
                .collect(),
            flags: None,
            footer: None,
            image: None,
            kind: kind.into(),
            provider: None,
            thumbnail: None,
            timestamp: None,
            title: title.map(Into::into),
            url: None,
            video: None,
        }
    }

    /// A guild message from author 9 in channel 7, as gateway JSON decodes it.
    fn discord_message(
        bot: bool,
        content: &str,
        embeds: Vec<Embed>,
        edited_micros: Option<i64>,
    ) -> DiscordMessage {
        let mut message: DiscordMessage = serde_json::from_value(json!({
            "id": "42",
            "channel_id": "7",
            "guild_id": "5",
            "content": content,
            "timestamp": "2024-01-01T00:00:00.000000+00:00",
            "edited_timestamp": null,
            "author": { "id": "9", "username": "ada", "discriminator": "0", "bot": bot },
            "attachments": [],
            "embeds": [],
            "mentions": [],
            "mention_roles": [],
            "mention_everyone": false,
            "pinned": false,
            "tts": false,
            "type": 0,
        }))
        .expect("the fixture decodes as a message");
        message.embeds = embeds;
        message.edited_timestamp = edited_micros.map(|micros| {
            twilight_model::util::Timestamp::from_micros(micros).expect("the edit time")
        });
        message
    }

    fn text_of(parts: &[Part]) -> String {
        match &parts[0].content {
            PartContent::Text(text) => text.clone(),
            other => panic!("the first part is words, got {other:?}"),
        }
    }

    /// Image answers by URL, and every call it is handed, with no network
    /// behind it: the fake the ingestion fetch is pinned against. A URL with
    /// no arranged answer fails the way a dead CDN link does.
    struct FakeImages {
        answers: HashMap<String, Result<Vec<u8>, String>>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeImages {
        fn answering(answers: HashMap<String, Result<Vec<u8>, String>>) -> Self {
            Self {
                answers,
                calls: Mutex::new(Vec::new()),
            }
        }

        fn nothing() -> Self {
            Self::answering(HashMap::new())
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ImageFetcher for FakeImages {
        async fn fetch_image(&self, url: &str) -> Result<Vec<u8>, String> {
            self.calls.lock().unwrap().push(url.to_string());
            self.answers
                .get(url)
                .cloned()
                .unwrap_or_else(|| Err(format!("no fake answer for {url}")))
        }
    }

    /// One attachment on `message`, as gateway JSON decodes it: id 11, with
    /// the filename, URL and (when Discord gives one) content type a test names.
    fn with_attachment(
        message: &mut DiscordMessage,
        filename: &str,
        content_type: Option<&str>,
        url: &str,
    ) {
        let attachment = serde_json::from_value(json!({
            "id": "11",
            "filename": filename,
            "url": url,
            "proxy_url": url,
            "size": 3,
            "content_type": content_type,
        }))
        .expect("the fixture decodes as an attachment");
        message.attachments.push(attachment);
    }

    /// A message's file part, or the test's mistake named.
    fn file_of(part: &Part) -> &crate::channels::FilePart {
        match &part.content {
            PartContent::File(file) => file,
            other => panic!("the part is a file, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rich_embeds_ride_after_the_content_and_an_embed_only_message_is_heard() {
        let me: Id<UserMarker> = Id::new(1);
        let images = FakeImages::nothing();
        let rich = embed("rich", Some("Title"), Some("Desc"), &[("k", "v")]);
        let image = embed("image", Some("nope"), None, &[]);
        let message = discord_message(false, "look", vec![rich.clone(), image], None);
        let (parts, addressed) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "look\n\nTitle\n\nDesc\n\nk: v");
        assert!(!addressed, "embed words do not address the bot");

        let only = discord_message(false, "", vec![rich], None);
        let (parts, addressed) = heard(&only, me, &images)
            .await
            .expect("an embed alone is heard");
        assert_eq!(text_of(&parts), "Title\n\nDesc\n\nk: v");
        assert!(!addressed);

        let silent = discord_message(
            false,
            "",
            vec![embed("image", Some("nope"), None, &[])],
            None,
        );
        assert!(
            heard(&silent, me, &images).await.is_none(),
            "a non-rich embed says nothing"
        );
        assert!(images.calls().is_empty(), "no attachment, no fetch");
    }

    #[tokio::test]
    async fn a_bots_message_is_never_heard_even_for_its_embeds() {
        let me: Id<UserMarker> = Id::new(1);
        let rich = embed("rich", Some("Title"), None, &[]);
        let message = discord_message(true, "", vec![rich], None);
        assert!(heard(&message, me, &FakeImages::nothing()).await.is_none());
    }

    fn replying_to(
        mut message: DiscordMessage,
        referenced: DiscordMessage,
        kind: Option<MessageReferenceType>,
    ) -> DiscordMessage {
        use twilight_model::channel::message::MessageReference;
        message.reference = kind.map(|kind| MessageReference {
            channel_id: None,
            fail_if_not_exists: None,
            guild_id: None,
            kind,
            message_id: None,
        });
        message.referenced_message = Some(Box::new(referenced));
        message
    }

    /// A reply is heard with the message it answers quoted before its own
    /// words, attributed to that message's author, its attachments enriched
    /// like the message's own. A bot's message is quoted when it is the one
    /// answered, while a forward's reference is not a reply at all.
    #[tokio::test]
    async fn a_reply_is_heard_quoted_before_its_own_words_with_its_attachments_enriched() {
        let me: Id<UserMarker> = Id::new(1);
        let rich = embed("rich", Some("Title"), Some("Desc"), &[("k", "v")]);
        let mut answered = discord_message(false, "first line\nsecond line", vec![rich], None);
        answered.author.global_name = Some("Ada Lovelace".to_string());
        with_attachment(
            &mut answered,
            "cat.png",
            Some("image/png"),
            "https://cdn.invalid/cat.png",
        );
        let own = discord_message(false, "my answer", vec![], None);
        let message = replying_to(own, answered, Some(MessageReferenceType::Default));
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/cat.png".to_string(),
            Ok(b"png".to_vec()),
        )]));
        let (parts, addressed) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(
            text_of(&parts),
            "> Ada Lovelace: first line\n> second line\n>\n> Title\n>\n> Desc\n>\n> k: v\n\nmy answer"
        );
        assert!(!addressed, "answering a person does not address the bot");
        let image = file_of(&parts[1]);
        assert_eq!(image.name.as_deref(), Some("cat.png"));
        assert_eq!(image.mime_type.as_deref(), Some("image/png"));
        assert_eq!(image.source, FileSource::Bytes(b"png".to_vec()));
        assert_eq!(
            parts[1].metadata["discord_attachment_id"].as_str(),
            Some("11")
        );
        assert_eq!(images.calls(), vec!["https://cdn.invalid/cat.png"]);

        // Replying to the bot itself still quotes it, without addressing it.
        let mut bot_said = discord_message(true, "here is the thing", vec![], None);
        bot_said.author.id = me;
        bot_said.author.global_name = Some("Tsukuyomi".to_string());
        let own = discord_message(false, "thanks", vec![], None);
        let message = replying_to(own, bot_said, Some(MessageReferenceType::Default));
        let (parts, addressed) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "> Tsukuyomi: here is the thing\n\nthanks");
        assert!(!addressed, "a reply to the bot is not a mention of it");

        // A forward's reference points at a snapshot, never a reply quote.
        let answered = discord_message(false, "first line", vec![], None);
        let own = discord_message(false, "forwarding", vec![], None);
        let message = replying_to(own, answered, Some(MessageReferenceType::Forward));
        let (parts, addressed) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "forwarding");
        assert!(!addressed);
        assert_eq!(images.calls(), vec!["https://cdn.invalid/cat.png"]);
    }

    /// A forwarded message's snapshot is heard as block-quoted words after the
    /// forwarding message's own (which is usually empty), and its attachments
    /// are enriched like the message's own: an image fetched inline with its
    /// metadata intact, a non-image left at its URL.
    #[tokio::test]
    async fn a_forwarded_snapshot_is_heard_quoted_with_its_attachments_enriched() {
        let me: Id<UserMarker> = Id::new(1);
        let mut message = discord_message(false, "", vec![], None);
        let snapshot: MessageSnapshot = serde_json::from_value(json!({
            "message": {
                "attachments": [
                    {
                        "id": "11",
                        "filename": "cat.png",
                        "url": "https://cdn.invalid/cat.png",
                        "proxy_url": "https://cdn.invalid/cat.png",
                        "size": 3,
                        "content_type": "image/png"
                    },
                    {
                        "id": "12",
                        "filename": "notes.txt",
                        "url": "https://cdn.invalid/notes.txt",
                        "proxy_url": "https://cdn.invalid/notes.txt",
                        "size": 3,
                        "content_type": "text/plain"
                    }
                ],
                "components": [],
                "content": "first line\nsecond line",
                "edited_timestamp": null,
                "embeds": [{
                    "type": "rich",
                    "title": "Title",
                    "description": "Desc"
                }],
                "mentions": [],
                "mention_roles": [],
                "sticker_items": [],
                "timestamp": "2024-01-01T00:00:00.000000+00:00",
                "type": 0
            }
        }))
        .expect("the fixture decodes as a snapshot");
        message.message_snapshots.push(snapshot);
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/cat.png".to_string(),
            Ok(b"png".to_vec()),
        )]));
        let (parts, addressed) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(
            text_of(&parts),
            "> first line\n> second line\n>\n> Title\n>\n> Desc"
        );
        assert!(!addressed, "a forward does not address the bot by itself");
        let image = file_of(&parts[1]);
        assert_eq!(image.name.as_deref(), Some("cat.png"));
        assert_eq!(image.mime_type.as_deref(), Some("image/png"));
        assert_eq!(image.source, FileSource::Bytes(b"png".to_vec()));
        assert_eq!(
            parts[1].metadata["discord_attachment_id"].as_str(),
            Some("11")
        );
        let notes = file_of(&parts[2]);
        assert_eq!(notes.name.as_deref(), Some("notes.txt"));
        assert_eq!(notes.mime_type.as_deref(), Some("text/plain"));
        assert_eq!(
            notes.source,
            FileSource::Uri("https://cdn.invalid/notes.txt".to_string())
        );
        assert_eq!(images.calls(), vec!["https://cdn.invalid/cat.png"]);
    }

    /// Regression (prod 2026-12-14): a Discord image reached the model as its
    /// expiring CDN URL; the provider read it once, and the model then wasted
    /// tool steps fetching the dead URL herself (`bash` curl saved the 404 as
    /// the .jpg, `read` answered "no longer available"). The bytes are fetched
    /// at ingestion, while the signed URL is fresh, and ride inline — with
    /// Discord's name and type, its extension standing in when Discord gives
    /// no `content_type`.
    #[tokio::test]
    async fn an_image_attachment_is_fetched_at_ingestion_and_rides_inline() {
        let me: Id<UserMarker> = Id::new(1);
        let mut message = discord_message(false, "look", vec![], None);
        with_attachment(
            &mut message,
            "cat.png",
            Some("image/png"),
            "https://cdn.invalid/cat.png",
        );
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/cat.png".to_string(),
            Ok(b"png-bytes".to_vec()),
        )]));
        let (parts, _) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "look", "the arrival's words ride intact");
        let file = file_of(&parts[1]);
        assert_eq!(file.name.as_deref(), Some("cat.png"));
        assert_eq!(file.mime_type.as_deref(), Some("image/png"));
        assert_eq!(file.source, FileSource::Bytes(b"png-bytes".to_vec()));
        assert_eq!(
            parts[1].metadata["discord_attachment_id"].as_str(),
            Some("11"),
            "the attachment id rides the inline part as it rode the URL part"
        );
        assert_eq!(images.calls(), vec!["https://cdn.invalid/cat.png"]);

        // No content_type from Discord: the filename's extension types it,
        // and that resolved type is what rides the inline part.
        let mut message = discord_message(false, "", vec![], None);
        with_attachment(&mut message, "dog.jpg", None, "https://cdn.invalid/dog.jpg");
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/dog.jpg".to_string(),
            Ok(vec![1, 2, 3]),
        )]));
        let (parts, _) = heard(&message, me, &images).await.expect("heard");
        let file = file_of(&parts[0]);
        assert_eq!(file.name.as_deref(), Some("dog.jpg"));
        assert_eq!(file.mime_type.as_deref(), Some("image/jpeg"));
        assert_eq!(file.source, FileSource::Bytes(vec![1, 2, 3]));
    }

    /// Past the inline bound the bytes stay at the URL, as they always were:
    /// fetched, measured, and refused inline — never truncated into the turn.
    #[tokio::test]
    async fn an_image_past_the_inline_bound_rides_as_its_url() {
        let me: Id<UserMarker> = Id::new(1);
        let mut message = discord_message(false, "look", vec![], None);
        with_attachment(
            &mut message,
            "huge.png",
            Some("image/png"),
            "https://cdn.invalid/huge.png",
        );
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/huge.png".to_string(),
            Ok(vec![0u8; MAX_INLINE_FILE_BYTES + 1]),
        )]));
        let (parts, _) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "look");
        let file = file_of(&parts[1]);
        assert_eq!(file.name.as_deref(), Some("huge.png"));
        assert_eq!(file.mime_type.as_deref(), Some("image/png"));
        assert_eq!(
            file.source,
            FileSource::Uri("https://cdn.invalid/huge.png".to_string())
        );
    }

    /// A fetch that fails degrades to the URL part and nothing worse: the
    /// words, the name and the type ride exactly as before the fetch existed.
    #[tokio::test]
    async fn a_failed_image_fetch_rides_as_its_url_and_the_arrival_intact() {
        let me: Id<UserMarker> = Id::new(1);
        let mut message = discord_message(false, "look", vec![], None);
        with_attachment(
            &mut message,
            "gone.png",
            Some("image/png"),
            "https://cdn.invalid/gone.png",
        );
        let images = FakeImages::answering(HashMap::from([(
            "https://cdn.invalid/gone.png".to_string(),
            Err("https://cdn.invalid/gone.png answered HTTP 404".to_string()),
        )]));
        let (parts, _) = heard(&message, me, &images).await.expect("heard");
        assert_eq!(text_of(&parts), "look");
        let file = file_of(&parts[1]);
        assert_eq!(file.name.as_deref(), Some("gone.png"));
        assert_eq!(file.mime_type.as_deref(), Some("image/png"));
        assert_eq!(
            file.source,
            FileSource::Uri("https://cdn.invalid/gone.png".to_string())
        );
        assert_eq!(
            parts[1].metadata["discord_attachment_id"].as_str(),
            Some("11")
        );
    }

    /// Only images are fetched: a non-image rides at its URL by name without
    /// its URL ever being asked for, and a stated non-image type wins over an
    /// image filename, as the turn has always read the part.
    #[tokio::test]
    async fn a_non_image_attachment_is_never_fetched() {
        let me: Id<UserMarker> = Id::new(1);
        let mut message = discord_message(false, "look", vec![], None);
        with_attachment(
            &mut message,
            "notes.txt",
            Some("text/plain"),
            "https://cdn.invalid/notes.txt",
        );
        with_attachment(
            &mut message,
            "pretending.png",
            Some("text/plain"),
            "https://cdn.invalid/pretending.png",
        );
        // Answers arranged for both, so a fetch would visibly succeed —
        // and visibly happen in `calls`.
        let images = FakeImages::answering(HashMap::from([
            (
                "https://cdn.invalid/notes.txt".to_string(),
                Ok(b"hi".to_vec()),
            ),
            (
                "https://cdn.invalid/pretending.png".to_string(),
                Ok(b"hi".to_vec()),
            ),
        ]));
        let (parts, _) = heard(&message, me, &images).await.expect("heard");
        assert!(images.calls().is_empty(), "neither attachment was fetched");
        assert_eq!(text_of(&parts), "look");
        let notes = file_of(&parts[1]);
        assert_eq!(notes.name.as_deref(), Some("notes.txt"));
        assert_eq!(notes.mime_type.as_deref(), Some("text/plain"));
        assert_eq!(
            notes.source,
            FileSource::Uri("https://cdn.invalid/notes.txt".to_string())
        );
        let pretending = file_of(&parts[2]);
        assert_eq!(pretending.name.as_deref(), Some("pretending.png"));
        assert_eq!(pretending.mime_type.as_deref(), Some("text/plain"));
        assert_eq!(
            pretending.source,
            FileSource::Uri("https://cdn.invalid/pretending.png".to_string())
        );
    }

    #[tokio::test]
    async fn an_edit_arrives_once_per_edit_time_under_its_own_id() {
        let me: Id<UserMarker> = Id::new(1);
        let edited = 1_700_000_000_000_000i64;
        let mut seen = Seen::default();
        let message = discord_message(false, "fixed", vec![], Some(edited));
        match updated_arrival(&message, &mut seen) {
            Some(Updated::Edit { message_id }) => {
                assert_eq!(message_id, format!("#7/42@{edited}"));
            }
            Some(Updated::Preview { .. }) | None => panic!("an edit is a person arrival"),
        }
        // Heard in its spawned task exactly as a create is — classification
        // above only let it through, once, under its own id.
        let (parts, addressed) = heard(&message, me, &FakeImages::nothing())
            .await
            .expect("heard");
        assert_eq!(text_of(&parts), "fixed");
        assert!(!addressed);
        assert!(
            updated_arrival(&message, &mut seen).is_none(),
            "the same edit resent is not a second arrival"
        );
        let again = discord_message(false, "fixed again", vec![], Some(edited + 1));
        assert!(
            matches!(
                updated_arrival(&again, &mut seen),
                Some(Updated::Edit { .. })
            ),
            "a later edit is a new arrival"
        );
        let bots = discord_message(true, "fixed", vec![], Some(edited + 2));
        assert!(
            updated_arrival(&bots, &mut seen).is_none(),
            "a bot's edit is dropped"
        );
    }

    #[test]
    fn a_preview_arrives_once_with_only_the_embed_text_and_a_pin_is_nothing() {
        let mut seen = Seen::default();
        let rich = embed("rich", Some("Title"), Some("Desc"), &[("k", "v")]);
        let message = discord_message(false, "https://example.invalid", vec![rich], None);
        match updated_arrival(&message, &mut seen) {
            Some(Updated::Preview { parts, message_id }) => {
                assert_eq!(message_id, "#7/42:preview");
                assert_eq!(
                    text_of(&parts),
                    "Title\n\nDesc\n\nk: v",
                    "the heard content is not repeated"
                );
            }
            Some(Updated::Edit { .. }) | None => panic!("a preview is an overheard arrival"),
        }
        assert!(
            updated_arrival(&message, &mut seen).is_none(),
            "one preview per message"
        );
        let pin = discord_message(false, "hi", vec![], None);
        assert!(
            updated_arrival(&pin, &mut seen).is_none(),
            "no edit, no embeds: nothing"
        );
        let bots = discord_message(true, "", vec![embed("rich", Some("T"), None, &[])], None);
        assert!(
            updated_arrival(&bots, &mut seen).is_none(),
            "a bot's preview is dropped"
        );
    }
}
