//! The pots side, as HTTP: the bot's web channel, its rooms, their messages and their
//! stream.
//!
//! # The routes
//!
//! Every one of these is served by `src/channels/web/index.ts` in the pots repository, at
//! `<base>` (`http://100.123.127.111:8787` on the tailnet, or whatever `--pots` says):
//!
//! | method and path | answer | used for |
//! |---|---|---|
//! | `GET /api/health` | `{ok, channel, places, watching}` | `check` |
//! | `GET /api/me` | `{channel, user, person, bot, auth}` | `check` |
//! | `GET /api/places` | `{places: [{place, name, kind, at}]}` | finding a room |
//! | `POST /api/places` `{name}` | `{place: {address, name, kind}}` | making one |
//! | `GET /api/places/<room>/messages?limit=N` | `{place, messages: [...]}` | `session/load` |
//! | `POST /api/places/<room>/messages` `{text}` | `{event, place, message, at, working, steer}` | a prompt |
//! | `GET /api/places/<room>/stream` | SSE, see below | what the turn does |
//!
//! The stream's frames are `event: <type>` / `data: <json>` with an `id:` on everything
//! the room publishes. The types are `hello`, `message`, `turn`, `wake`, `answered` and
//! `child`; `turn` carries the work bus's `kind` (`start`, `end` and `abort` for a turn's
//! bounds, `think`, `text`, `tool` and `result` for its content) and the journal line's
//! `event`. A browser reconnects by sending its last `id` back as `Last-Event-ID`, which is
//! why [`Events`] keeps the number and why the same trick is available here.
//!
//! # Authentication
//!
//! The channel is in `auth: "none"` mode today, so no token is needed. When it is not, the
//! token opens the page either as a `pots_web_token` cookie or as `Authorization: Bearer
//! <token>`, and [`Pots`] sends the bearer form — no cookie jar to keep. The token is never
//! written here: it comes from a flag or an environment variable, and holding none is a
//! legitimate configuration, not a bug.

use std::time::Duration;

use stable_eyre::eyre::{Context, Result, bail};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where the bot's web channel is unless told otherwise: the loopback port of a gateway
/// on this machine. Across machines, it is the tailnet address (`--pots`).
pub const DEFAULT_BASE: &str = "http://127.0.0.1:8787";

/// How long an ordinary request may take. A tool-running turn is not one: the stream has
/// no timeout, because a turn legitimately outlives any number a network would pick.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest message the web channel takes, in characters (`MAX_TEXT` in its source).
pub const MAX_TEXT: usize = 16_000;

/// The client for one bot's web channel.
#[derive(Debug, Clone)]
pub struct Pots {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl Pots {
    /// A client for the channel at `base`, sending `token` when there is one.
    pub fn new(base: impl Into<String>, token: Option<String>) -> Result<Self> {
        let base = base.into().trim_end_matches('/').to_string();
        if !base.starts_with("http://") && !base.starts_with("https://") {
            bail!("the pots base URL must start with http:// or https://: {base}");
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("the HTTP client cannot be built")?;
        Ok(Self {
            base,
            token: token.filter(|token| !token.trim().is_empty()),
            http,
        })
    }

    /// The base URL, without its trailing slash.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Whether a token is sent.
    pub fn has_token(&self) -> bool {
        self.token.is_some()
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let request = self
            .http
            .request(method, format!("{}{}", self.base, path));
        match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    async fn answer<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        response: reqwest::Response,
    ) -> Result<T> {
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .with_context(|| format!("reading pots' answer to {path}"))?;
        if !status.is_success() {
            let said = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|value| {
                    value
                        .get("error")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| String::from_utf8_lossy(&bytes).trim().to_string());
            bail!("pots answered {status} for {path}: {said}");
        }
        serde_json::from_slice(&bytes)
            .with_context(|| format!("pots' answer to {path} is not the JSON expected"))
    }

    /// `GET /api/health`: the channel is up, and what it is watching.
    pub async fn health(&self) -> Result<Health> {
        let path = "/api/health";
        let response = self.request(reqwest::Method::GET, path).send().await?;
        self.answer(path, response).await
    }

    /// `GET /api/me`: whose channel this is.
    pub async fn me(&self) -> Result<Me> {
        let path = "/api/me";
        let response = self.request(reqwest::Method::GET, path).send().await?;
        self.answer(path, response).await
    }

    /// `GET /api/places`: every room of the channel.
    pub async fn places(&self) -> Result<Vec<Place>> {
        let path = "/api/places";
        let response = self.request(reqwest::Method::GET, path).send().await?;
        let answer: Places = self.answer(path, response).await?;
        Ok(answer.places)
    }

    /// The room `name`, making it if it is not there yet.
    ///
    /// A room is remembered by the channel from the moment something is posted to it, but
    /// a room nobody has written in has no list entry, and `POST /api/places` is how the
    /// page makes one. Doing it before the first prompt means the session exists whether
    /// or not the first turn says anything.
    pub async fn ensure_place(&self, name: &str) -> Result<Place> {
        if let Some(place) = self
            .places()
            .await?
            .into_iter()
            .find(|place| place.name == name)
        {
            return Ok(place);
        }
        let path = "/api/places";
        let response = self
            .request(reqwest::Method::POST, path)
            .json(&serde_json::json!({ "name": name }))
            .send()
            .await?;
        let answer: Made = self.answer(path, response).await?;
        Ok(answer.place)
    }

    /// `GET /api/places/<room>/messages`: the room's conversation so far, oldest first.
    pub async fn history(&self, room: &str, limit: usize) -> Result<Vec<Message>> {
        let path = format!("/api/places/{room}/messages?limit={limit}");
        let response = self.request(reqwest::Method::GET, &path).send().await?;
        let answer: History = self.answer(&path, response).await?;
        Ok(answer.messages)
    }

    /// `POST /api/places/<room>/messages`: say something to the bot.
    ///
    /// The bot is woken by the message the way it is woken by any channel's, so the answer
    /// comes back on the room's stream, not in this response.
    pub async fn send(&self, room: &str, text: &str, steer: bool) -> Result<Posted> {
        if text.trim().is_empty() {
            bail!("a prompt needs text");
        }
        if text.chars().count() > MAX_TEXT {
            bail!(
                "the prompt is {} characters; pots takes {MAX_TEXT}",
                text.chars().count()
            );
        }
        let path = format!("/api/places/{room}/messages");
        let response = self
            .request(reqwest::Method::POST, &path)
            .json(&serde_json::json!({ "text": text, "steer": steer }))
            .send()
            .await?;
        self.answer(&path, response).await
    }

    /// `GET /api/places/<room>/stream`: the room as it happens.
    ///
    /// `after` is the last frame number this reader already has, sent as `Last-Event-ID`
    /// so the channel resumes rather than replaying the running turn; `None` asks for the
    /// turn that is running now, which is what a reader that just arrived is owed.
    pub async fn stream(&self, room: &str, after: Option<u64>) -> Result<Events> {
        let path = format!("/api/places/{room}/stream");
        let mut request = self
            .request(reqwest::Method::GET, &path)
            .header("accept", "text/event-stream");
        if let Some(id) = after {
            request = request.header("last-event-id", id.to_string());
        }
        let response = request.send().await?;
        if !response.status().is_success() {
            let status = response.status();
            let said = response.text().await.unwrap_or_default();
            bail!("pots answered {status} for {path}: {}", said.trim());
        }
        Ok(Events {
            stream: Box::pin(response.bytes_stream()),
            buffer: Vec::new(),
            last_id: after,
        })
    }
}

/// The channel's answer to `GET /api/health`.
#[derive(Debug, Clone, Deserialize)]
pub struct Health {
    /// Whether the channel is serving.
    pub ok: bool,
    /// The channel's id, `web`.
    pub channel: String,
    /// How many rooms it remembers.
    #[serde(default)]
    pub places: usize,
    /// Whether a work bus is feeding its streams.
    #[serde(default)]
    pub watching: bool,
}

/// The channel's answer to `GET /api/me`.
#[derive(Debug, Clone, Deserialize)]
pub struct Me {
    /// The channel's id.
    pub channel: String,
    /// The person messages from the page are attributed to.
    pub user: String,
    /// That person's address, `web:@<user>`.
    pub person: String,
    /// The bot's name.
    pub bot: String,
    /// `token` or `none`.
    pub auth: String,
}

/// One room of the channel, as the list and `POST /api/places` give it.
#[derive(Debug, Clone, Deserialize)]
pub struct Place {
    /// The place's address, `web:#<name>`.
    ///
    /// The list calls this field `place` and `POST /api/places` calls it `address`; they
    /// are the same string, and both are accepted rather than making the caller care.
    #[serde(alias = "address")]
    pub place: String,
    /// The room's name, what follows `web:#`.
    pub name: String,
    /// `dm` for every room of this channel: it is one user talking to one bot.
    pub kind: String,
    /// When the room was last used, in ms.
    #[serde(default)]
    pub at: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
struct Places {
    places: Vec<Place>,
}

#[derive(Debug, Clone, Deserialize)]
struct Made {
    place: Place,
}

/// One message of a room, as the page reads it.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    /// The message's address, `web:#<room>/<id>`.
    pub address: String,
    /// The place it is in.
    pub place: String,
    /// Who wrote it, when the channel says.
    #[serde(default)]
    pub person: Option<String>,
    /// Their display name.
    #[serde(default)]
    pub person_name: Option<String>,
    /// Whether the bot wrote it.
    #[serde(default)]
    pub from_me: bool,
    /// What it says.
    pub text: String,
    /// When it was written, in ms.
    pub at: u64,
}

#[derive(Debug, Clone, Deserialize)]
struct History {
    messages: Vec<Message>,
}

/// What `POST .../messages` answers: the event it made, and whether the bot is working.
#[derive(Debug, Clone, Deserialize)]
pub struct Posted {
    /// The id of the event the message became.
    pub event: String,
    /// The place it went to.
    pub place: String,
    /// The message's address.
    pub message: String,
    /// When it was stored, in ms.
    pub at: u64,
    /// Whether the bot was already working in the room when the message arrived.
    #[serde(default)]
    pub working: bool,
    /// Whether the message asked to join the turn that was running.
    #[serde(default)]
    pub steer: bool,
}

/// One frame of a room's stream, with the number a reader resumes from.
#[derive(Debug, Clone)]
pub struct Event {
    /// The frame's number in the room's stream: what `Last-Event-ID` takes.
    pub id: Option<u64>,
    /// When the channel published it, in ms.
    pub at: u64,
    /// What happened.
    pub frame: Frame,
}

/// What a room's stream carries.
#[derive(Debug, Clone)]
pub enum Frame {
    /// The first frame of a stream: the room, whether the bot works there, and the newest
    /// number the room has.
    Hello {
        /// The room, `web:#<room>`.
        place: String,
        /// Whether a turn is running in it now.
        working: bool,
        /// The newest frame number of the room, so a reader can tell it fell behind.
        newest: u64,
    },
    /// A message was posted to the room: the user's, or the bot's.
    Message(Message),
    /// One line of the turn running in the room. `kind` is the work bus's: `start`, `end`
    /// and `abort` for the turn's bounds; `think`, `text`, `tool`, `result` and `send` for
    /// what it did.
    Turn {
        /// Which line of the work bus.
        kind: String,
        /// The journal line's data, masked and cut by pots before it ever left the gateway.
        event: Value,
    },
    /// A wake: the turn was decided to start, or not to.
    Wake {
        /// The wake's own record.
        event: Value,
    },
    /// A form of the bot's was answered on the page.
    Answered {
        /// The message whose form it is.
        message: String,
        /// What the person answered.
        values: Value,
    },
    /// A child session's state changed.
    Child {
        /// The child, as the page shows it.
        child: Value,
    },
    /// A frame this build does not know. It is carried, not refused: the protocol grows.
    Other {
        /// The frame's `type`.
        kind: String,
        /// Everything it carried.
        data: Value,
    },
}

/// A room's stream, as events rather than bytes.
pub struct Events {
    stream: std::pin::Pin<
        Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>,
    >,
    buffer: Vec<u8>,
    last_id: Option<u64>,
}

impl Events {
    /// The next frame, `None` when the channel closed the stream.
    ///
    /// A comment (`: ping`) and a field this build does not know are skipped: neither is
    /// an event, and neither is an error.
    pub async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            if let Some(event) = self.take_event()? {
                return Ok(Some(event));
            }
            match self.stream.next().await {
                Some(Ok(bytes)) => self.buffer.extend_from_slice(&bytes),
                Some(Err(error)) => return Err(error).context("reading the room's stream"),
                None => {
                    // A stream that ended on a complete event still owes that event: it was
                    // read, so it is answered before the close is.
                    if let Some(event) = self.take_event()? {
                        return Ok(Some(event));
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// The number of the last frame read, for a reconnect.
    pub fn last_id(&self) -> Option<u64> {
        self.last_id
    }

    /// Take one whole event out of the buffer, if it holds one.
    ///
    /// A block with no `data:` is not an event — the channel opens every stream with
    /// `retry: 3000`, which is a field for a browser's `EventSource` and nothing to read
    /// here — so it is taken and the next block is looked at, in the same buffer. Returning
    /// "nothing yet" with an event still in the buffer would wait for bytes that may never
    /// come: the live channel sends its hello in the same chunk as its retry line.
    fn take_event(&mut self) -> Result<Option<Event>> {
        loop {
            let Some(end) = event_boundary(&self.buffer) else {
                return Ok(None);
            };
            let block: Vec<u8> = self.buffer.drain(..end).collect();
            // The blank line that ended the block, and any other line break before the
            // next one: a line break is never content, so skipping all of them cannot eat
            // an event.
            let skip = self
                .buffer
                .iter()
                .position(|byte| *byte != b'\r' && *byte != b'\n')
                .unwrap_or(self.buffer.len());
            self.buffer.drain(..skip);
            let text = String::from_utf8_lossy(&block);
            let Some(raw) = RawEvent::parse(&text) else {
                continue;
            };
            let event = raw.into_event()?;
            if let Some(id) = event.id {
                self.last_id = Some(id);
            }
            return Ok(Some(event));
        }
    }
}

/// Where the next event's block ends: the index of the first blank line.
fn event_boundary(buffer: &[u8]) -> Option<usize> {
    let mut index = 0;
    while index < buffer.len() {
        match buffer[index] {
            b'\n' => {
                if buffer.get(index + 1) == Some(&b'\n') {
                    return Some(index);
                }
                if buffer.get(index + 1) == Some(&b'\r') && buffer.get(index + 2) == Some(&b'\n')
                {
                    return Some(index);
                }
            }
            b'\r'
                if buffer.get(index + 1) == Some(&b'\n')
                    && (buffer.get(index + 2) == Some(&b'\n')
                        || (buffer.get(index + 2) == Some(&b'\r')
                            && buffer.get(index + 3) == Some(&b'\n'))) =>
            {
                return Some(index);
            }
            _ => {}
        }
        index += 1;
    }
    None
}

/// One event's fields, before the JSON is read.
#[derive(Debug, Default)]
struct RawEvent {
    id: Option<u64>,
    data: String,
}

impl RawEvent {
    fn parse(block: &str) -> Option<Self> {
        let mut event = RawEvent::default();
        let mut has_data = false;
        for line in block.lines() {
            let line = line.strip_suffix('\r').unwrap_or(line);
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            let (field, value) = match line.split_once(':') {
                Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
                None => (line, ""),
            };
            match field {
                "id" => event.id = value.trim().parse().ok(),
                "data" => {
                    if has_data {
                        event.data.push('\n');
                    }
                    event.data.push_str(value);
                    has_data = true;
                }
                // `event:` names the frame and the data's own `type` repeats it; `retry:`
                // is for a browser's EventSource. Neither changes what is read here.
                _ => {}
            }
        }
        has_data.then_some(event)
    }

    fn into_event(self) -> Result<Event> {
        let value: Value = serde_json::from_str(&self.data)
            .context("a frame of the room's stream is not JSON")?;
        let at = value.get("at").and_then(Value::as_u64).unwrap_or_default();
        Ok(Event {
            id: self.id,
            at,
            frame: Frame::from_value(value),
        })
    }
}

impl Frame {
    /// The frame a stream's `data` is, by its `type`.
    fn from_value(value: Value) -> Self {
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        match kind.as_str() {
            "hello" => Frame::Hello {
                place: string_at(&value, &["place"]),
                working: value
                    .get("working")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                newest: value.get("id").and_then(Value::as_u64).unwrap_or_default(),
            },
            "message" => match serde_json::from_value::<Message>(value.get("message").cloned().unwrap_or_default()) {
                Ok(message) => Frame::Message(message),
                Err(error) => Frame::Other {
                    kind: format!("message that is not one: {error}"),
                    data: value,
                },
            },
            "turn" => Frame::Turn {
                kind: string_at(&value, &["kind"]),
                event: value.get("event").cloned().unwrap_or(Value::Null),
            },
            "wake" => Frame::Wake {
                event: value.get("event").cloned().unwrap_or(Value::Null),
            },
            "answered" => Frame::Answered {
                message: string_at(&value, &["message"]),
                values: value.get("values").cloned().unwrap_or(Value::Null),
            },
            "child" => Frame::Child {
                child: value.get("child").cloned().unwrap_or(Value::Null),
            },
            _ => Frame::Other { kind, data: value },
        }
    }
}

/// A string field of `value`, the first of `keys` that is one.
fn string_at(value: &Value, keys: &[&str]) -> String {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .unwrap_or_default()
        .to_string()
}

/// The channel's answer to `POST /api/places` and the health probe, as JSON that is only
/// read for `check`.
#[derive(Debug, Clone, Serialize)]
pub struct Probe {
    /// The base URL asked.
    pub base: String,
    /// Whether the channel answered.
    pub ok: bool,
    /// What it said, or why it did not.
    pub detail: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_block_ends_at_a_blank_line() {
        let mut buffer = b"id: 4\nevent: turn\ndata: {\"a\":1}\n\nid: 5".to_vec();
        let end = event_boundary(&buffer).expect("a boundary");
        let block: Vec<u8> = buffer.drain(..end).collect();
        assert_eq!(String::from_utf8_lossy(&block), "id: 4\nevent: turn\ndata: {\"a\":1}");
        // The blank line is the separator, not the start of the next event.
        let skip = buffer
            .iter()
            .position(|byte| *byte != b'\r' && *byte != b'\n')
            .unwrap_or(buffer.len());
        buffer.drain(..skip);
        assert_eq!(String::from_utf8_lossy(&buffer), "id: 5");
    }

    #[test]
    fn an_event_with_a_comment_and_a_retry_line_is_still_one_event() {
        let raw = RawEvent::parse(": ping\nretry: 3000\nid: 7\ndata: {\"type\":\"hello\",\"at\":5}\n")
            .expect("data");
        assert_eq!(raw.id, Some(7));
        let event = raw.into_event().expect("an event");
        assert_eq!(event.at, 5);
        assert!(matches!(event.frame, Frame::Hello { .. }));
    }

    #[test]
    fn a_block_without_data_is_not_an_event() {
        assert!(RawEvent::parse(": ping\n").is_none());
        assert!(RawEvent::parse("retry: 3000\n").is_none());
    }

    #[test]
    fn a_retry_line_and_an_event_in_one_chunk_give_the_event() {
        // What the live channel sends first: the retry line, a blank line, and the hello,
        // in a single chunk. A reader that stops at "nothing yet" after the retry line
        // waits forever for a second chunk that is already here.
        let mut events = Events {
            stream: Box::pin(futures_util::stream::empty()),
            buffer: b"retry: 3000\n\nevent: hello\ndata: {\"type\":\"hello\",\"at\":7}\n\n".to_vec(),
            last_id: None,
        };
        let event = events
            .take_event()
            .expect("a parse")
            .expect("the hello after the retry line");
        assert_eq!(event.at, 7);
        assert!(matches!(event.frame, Frame::Hello { .. }));
        assert!(events.buffer.is_empty());
    }

    #[test]
    fn the_frames_this_build_knows_are_read_and_the_rest_are_carried() {
        let value: Value = serde_json::from_str(
            r#"{"type":"turn","kind":"tool","event":{"name":"bash"},"at":9}"#,
        )
        .unwrap();
        match Frame::from_value(value) {
            Frame::Turn { kind, event } => {
                assert_eq!(kind, "tool");
                assert_eq!(event["name"], "bash");
            }
            other => panic!("a turn frame was read as {other:?}"),
        }
        let value: Value = serde_json::from_str(r#"{"type":"future","at":1}"#).unwrap();
        assert!(matches!(
            Frame::from_value(value),
            Frame::Other { kind, .. } if kind == "future"
        ));
    }
}
