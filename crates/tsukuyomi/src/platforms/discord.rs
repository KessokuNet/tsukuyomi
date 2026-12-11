//! Discord, through twilight: one gateway shard, every channel a context.
//!
//! Addresses are pots': a channel (or a thread, which Discord makes a channel) is
//! `discord:#<channel>` and is the context, a message is `discord:#<channel>/<message>` (or
//! `#<channel>/<thread>/<message>`), and a person is `discord:@<user>`. A message's address is
//! its `messageId`, so one the gateway redelivers is the same arrival, not a second turn.
//!
//! # What wakes the bot
//!
//! The gate proper does not exist yet, so this platform applies the cheap rules
//! `docs/a2a-native.md` gives an adapter: a **direct message** or a **mention** is addressed
//! to the bot, and nothing else is sent at all. A bot's own messages, and every other bot's,
//! are never read. Without that, every line in every channel the bot can see would be a turn.
//!
//! # What an answer looks like
//!
//! A reply to the message that woke it, split at Discord's 2000-character limit (on a line
//! break when there is one), with **no mentions allowed**: what a model writes is not an
//! instruction to ping `@everyone`, and the platform's limits are the platform's to keep.
//!
//! # What the agent does itself
//!
//! `send` posts to a channel, replies to a message, or DMs a person; it refuses a text over the
//! limit rather than cutting it, and lets the agent mention people (never `@everyone` or a
//! role) by writing their address in angle brackets. `react` adds or takes away a reaction.
//! Everything else — editing a message, opening a thread, pinning — goes through the `call`
//! tool, as Discord's REST API documents them — `"POST /channels/123/threads"` with the
//! JSON body as params ([`Platform::call`]). The request goes out through twilight's client, so
//! it shares the bot's token and its rate limits, and Discord's own error comes back verbatim.
//!
//! The token comes from `[discord]`'s `env` or `file`, the rule every secret here follows.
//! The bot needs the privileged Message Content intent enabled in the developer portal, or
//! guild messages arrive with empty content.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use a2a::SendMessageResponse;
use a2a_server::RequestHandler;
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use twilight_gateway::{
    CloseFrame, Event, EventTypeFlags, Intents, Shard, ShardId, StreamExt as _,
};
use twilight_http::Client;
use twilight_http::request::{Method, RequestBuilder};
use twilight_model::channel::Message as DiscordMessage;
use twilight_model::channel::message::AllowedMentions;
use twilight_model::id::Id;
use twilight_model::id::marker::{ChannelMarker, MessageMarker, UserMarker};

use super::{Error, Platform, Seen, Stop, request, stopped};
use crate::wire::Wire;

/// The longest message Discord accepts, in characters.
const LIMIT: usize = 2000;

/// A Discord bot connection. Holds the token, so it has no `Debug`.
pub struct Discord {
    token: String,
    http: Arc<Client>,
    /// The DM channel of each person the bot has written to, by user id.
    dms: Mutex<HashMap<String, String>>,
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
        }
    }

    /// One REST request with the bot's token: `path` without its leading `/`, `body` as JSON.
    /// Answers with Discord's JSON, or `null` for an empty answer (a 204).
    async fn rest(&self, verb: Method, path: String, body: Option<&Value>) -> Result<Value, Error> {
        let mut request = RequestBuilder::raw(verb, path);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = self.http.request::<Value>(request.build()?).await?;
        let answer = response.bytes().await?;
        if answer.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&answer)?)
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

    async fn run(&self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        let http = &self.http;
        let intents = Intents::GUILD_MESSAGES | Intents::DIRECT_MESSAGES | Intents::MESSAGE_CONTENT;
        let mut shard = Shard::new(ShardId::ONE, self.token.clone(), intents);
        let wanted = EventTypeFlags::READY | EventTypeFlags::MESSAGE_CREATE;

        let seen = Arc::new(Mutex::new(Seen::default()));
        let mut sends = JoinSet::new();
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
                }
                Event::MessageCreate(created) => {
                    // Before `Ready` the bot does not know its own id, so cannot tell a
                    // mention of itself from one of anybody.
                    let Some(me) = me else { continue };
                    let Some(text) = to_me(&created.message, me) else {
                        continue;
                    };
                    sends.spawn(answer(
                        Arc::clone(&wire),
                        Arc::clone(http),
                        Arc::clone(&seen),
                        &created.message,
                        text,
                    ));
                }
                _ => {}
            }
            // Reap what has finished, so a long-lived connection does not keep every send.
            while sends.try_join_next().is_some() {}
        }
        while sends.join_next().await.is_some() {}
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

/// An address (without `discord:`) as a target: `#c`, `#c/m`, `#c/thread/m` or `@user`.
fn target(address: &str) -> Result<Target, Error> {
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

/// The text as Discord takes it: a person or channel address in angle brackets (also with an
/// extra `@`) becomes a mention.
fn outgoing(text: &str) -> String {
    text.replace("<@discord:@", "<@")
        .replace("<discord:@", "<@")
        .replace("<@discord:#", "<#")
        .replace("<discord:#", "<#")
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
fn answer(
    wire: Arc<Wire>,
    http: Arc<Client>,
    seen: Arc<Mutex<Seen>>,
    message: &DiscordMessage,
    text: String,
) -> impl Future<Output = ()> + Send + 'static {
    let channel: Id<ChannelMarker> = message.channel_id;
    let replying_to: Id<MessageMarker> = message.id;
    let mut sent = request(
        &format!("#{channel}"),
        &format!("discord:@{}", message.author.id),
        &text,
    );
    sent.message.message_id = format!("#{channel}/{replying_to}");
    async move {
        let params = a2a_server::ServiceParams::new();
        let answer = match wire.send_message(&params, sent).await {
            Ok(SendMessageResponse::Message(answer)) => answer,
            Ok(SendMessageResponse::Task(task)) => {
                tracing::warn!(task = %task.id, "a Discord message was answered with a task");
                return;
            }
            Err(error) => {
                tracing::error!(%error, %channel, "a Discord message was not answered");
                return;
            }
        };
        let first = seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .first(&answer.message_id);
        let text = answer.text().unwrap_or_default();
        if !first || text.trim().is_empty() {
            return;
        }
        let nobody = AllowedMentions::default();
        for (index, part) in chunks(text, LIMIT).iter().enumerate() {
            let mut post = http
                .create_message(channel)
                .content(part)
                .allowed_mentions(Some(&nobody));
            if index == 0 {
                post = post.reply(replying_to).fail_if_not_exists(false);
            }
            if let Err(error) = post.await {
                tracing::error!(%error, %channel, "an answer could not be posted to Discord");
                return;
            }
        }
    }
}

/// What a message says to the bot, or `None` when it is not addressed to it.
fn to_me(message: &DiscordMessage, me: Id<UserMarker>) -> Option<String> {
    addressed(
        &message.content,
        message.author.bot,
        message.guild_id.is_none(),
        message.mentions.iter().any(|mention| mention.id == me),
        &me.to_string(),
    )
}

/// The cheap rules, on plain values: a bot is never answered, a DM always is, a guild message
/// only when it mentions `me` — and the mention itself is not part of what was said.
fn addressed(
    content: &str,
    from_a_bot: bool,
    direct: bool,
    mentioned: bool,
    me: &str,
) -> Option<String> {
    if from_a_bot || !(direct || mentioned) {
        return None;
    }
    let text = content
        .replace(&format!("<@{me}>"), "")
        .replace(&format!("<@!{me}>"), "");
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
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
    fn only_a_dm_or_a_mention_is_addressed_and_the_mention_is_dropped() {
        assert_eq!(addressed("hi", false, true, false, "1"), Some("hi".into()));
        assert_eq!(
            addressed("<@1> hi there", false, false, true, "1"),
            Some("hi there".into())
        );
        assert_eq!(
            addressed("<@!1>hi", false, false, true, "1"),
            Some("hi".into())
        );
        assert_eq!(addressed("hi", false, false, false, "1"), None, "chatter");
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
        for wrong in ["1", "#", "#a", "#1/", "@", "@x", "#1/2/3/4"] {
            assert!(target(wrong).is_err(), "{wrong}");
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
}
