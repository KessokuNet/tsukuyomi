//! A pots session as this bridge sees it: an id, a place to read it at, and the five
//! things a window on it needs.
//!
//! # Why an interface and not the web channel's routes
//!
//! The routes are how a session is reached **today**; they are not what a session is. The
//! contract below — attach, send, subscribe, history — is what this bridge depends on, and
//! it is deliberately smaller than any of the current endpoints: it says nothing about
//! rooms, messages or form answers. When pots grows a real session API, an implementation
//! of [`Sessions`] that speaks it is the whole change here, and the bridge does not move.
//!
//! # The id
//!
//! A session's id is **derived**, not allocated:
//!
//! ```text
//! cwd /home/cappy/Projects/foo   ──▶  room tsukuyomi-foo
//!                                    place web:#tsukuyomi-foo
//!                                    ACP session id pots:web:#tsukuyomi-foo
//! ```
//!
//! Three things follow, and all three are the point:
//!
//! * **It survives a restart.** The id is the same tomorrow, so `session/load` can find
//!   the same conversation after either end restarted, and a client that stores session
//!   ids keeps working.
//! * **It is addressable by the main agent.** The id names a place the bot already
//!   knows; the main turn can open `web:#tsukuyomi-foo` and read the same messages, so
//!   what Zed did is not in a second memory somewhere.
//! * **It says what it is.** `pots:web:#tsukuyomi-foo` is not an opaque handle to debug.
//!
//! Two directories with the same last component share a room (`/a/foo` and `/b/foo` both
//! become `tsukuyomi-foo`); `--room` pins one explicitly, and is the escape hatch when
//! that matters.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use serde_json::Value;

use crate::pots::{self, Pots};

/// The prefix a derived room name gets, so the bot's other rooms are not mixed in.
pub const DEFAULT_PREFIX: &str = "tsukuyomi";

/// The longest room name the web channel takes (`ROOM` in its source: 64).
pub const MAX_ROOM: usize = 64;

/// A pots session: what the bridge addresses, and what the bot can be shown later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    id: String,
    room: String,
    place: String,
}

impl Session {
    /// The session of `room`, with the id and place derived from it.
    pub fn new(room: &str) -> Result<Self> {
        if !room_is_valid(room) {
            bail!(
                "`{room}` is not a room name: lower-case letters, digits, `-` and `_`, \
                 starting with a letter or digit, at most {MAX_ROOM} characters"
            );
        }
        Ok(Self {
            id: format!("{ID_PREFIX}{PLACE_PREFIX}{room}"),
            room: room.to_string(),
            place: format!("{PLACE_PREFIX}{room}"),
        })
    }

    /// The session an ACP client asked for by id, as `session/load` does.
    ///
    /// Both `pots:web:#<room>` and a bare `web:#<room>` are understood, because the first
    /// is what this bridge answers and the second is what pots itself calls the place.
    pub fn from_id(id: &str) -> Result<Self> {
        let rest = id
            .strip_prefix(ID_PREFIX)
            .or_else(|| id.strip_prefix(PLACE_PREFIX))
            .with_context(|| format!("`{id}` is not a pots session id"))?;
        let rest = rest.strip_prefix(PLACE_PREFIX).unwrap_or(rest);
        Self::new(rest)
    }

    /// The ACP session id, `pots:web:#<room>`.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The pots room, `tsukuyomi-foo`.
    pub fn room(&self) -> &str {
        &self.room
    }

    /// The pots place, `web:#tsukuyomi-foo`: the conversation id the bot keeps.
    pub fn place(&self) -> &str {
        &self.place
    }
}

/// The prefix of a session id: it says which side owns the session.
pub const ID_PREFIX: &str = "pots:";

/// The prefix of a place address, as pots writes it.
pub const PLACE_PREFIX: &str = "web:#";

/// The session for a working directory, under `prefix`.
///
/// `prefix` is `--prefix` (default [`DEFAULT_PREFIX`]) and exists so two bots, or two
/// users of one bot, do not share rooms by accident.
pub fn session_for(prefix: &str, cwd: &Path) -> Result<Session> {
    Session::new(&room_for(prefix, cwd))
}

/// The room a working directory becomes: `<prefix>-<last component of cwd>`.
///
/// The last component is what a person calls the project; the full path is in the session
/// the client already knows. A path with no name of its own (`/`) is `root`.
pub fn room_for(prefix: &str, cwd: &Path) -> String {
    let prefix = slug(prefix);
    let name = cwd
        .file_name()
        .and_then(|name| name.to_str())
        .map(slug)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "root".to_string());
    let keep = MAX_ROOM.saturating_sub(prefix.len() + 1);
    let name: String = name.chars().take(keep).collect();
    format!("{prefix}-{}", name.trim_matches('-'))
}

/// `text` as a room-name part: lower-case, `[a-z0-9_-]` only, no run of dashes at an end.
fn slug(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last_dash = false;
    for character in text.chars() {
        let character = character.to_ascii_lowercase();
        if character.is_ascii_alphanumeric() || character == '_' {
            out.push(character);
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

/// Whether `room` is a name the web channel takes (`^[a-z0-9][a-z0-9_-]{0,63}$`).
fn room_is_valid(room: &str) -> bool {
    let mut characters = room.chars();
    let Some(first) = characters.next() else {
        return false;
    };
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && room.len() <= MAX_ROOM
        && room
            .chars()
            .all(|character| character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-' || character == '_')
}

/// One message of a session's past.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Whether the bot wrote it.
    pub from_me: bool,
    /// What it says.
    pub text: String,
    /// When it was written, in ms.
    pub at: u64,
}

/// What `send` accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    /// When the message was stored, in ms. Later than this is the answer.
    pub at: u64,
    /// Whether the bot was already working when it arrived, i.e. whether this prompt queues
    /// behind a turn rather than starting one.
    pub working: bool,
}

/// A line of the turn running in a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnKind {
    /// A turn started.
    Start,
    /// A turn ended.
    End,
    /// A turn ended before its end, with a reason.
    Abort,
    /// A piece of the model's reasoning.
    Think,
    /// A piece of the model's answer.
    Text,
    /// A tool call began. `data` is `{name, arguments}`.
    Tool,
    /// A tool call returned. `data` is `{name, exit, output, ms, bytes}`.
    Result,
    /// The turn sent a message: `{to, address, chars}`.
    Send,
    /// A line this build does not know, carried rather than refused.
    Other(String),
}

impl TurnKind {
    /// The work bus's word for the line, as a kind.
    pub fn from_word(word: &str) -> Self {
        match word {
            "start" => Self::Start,
            "end" => Self::End,
            "abort" => Self::Abort,
            "think" => Self::Think,
            "text" => Self::Text,
            "tool" => Self::Tool,
            "result" => Self::Result,
            "send" => Self::Send,
            other => Self::Other(other.to_string()),
        }
    }
}

/// What a session says as it happens.
#[derive(Debug, Clone)]
pub enum SessionEvent {
    /// The first event of a stream: the place, whether a turn is running, and the newest
    /// frame number.
    Ready {
        /// Whether a turn is running now.
        working: bool,
        /// The newest number the session's stream has.
        newest: u64,
    },
    /// A message arrived in the session.
    Message(Message),
    /// The turn did something.
    Turn {
        /// Which line of the turn it is.
        kind: TurnKind,
        /// The line's data, as pots masked and cut it.
        data: Value,
    },
    /// A wake was decided for the session.
    Wake {
        /// The wake's record.
        data: Value,
    },
    /// Anything else the session's stream carries.
    Other {
        /// The frame's type.
        kind: String,
        /// What it carried.
        data: Value,
    },
}

/// A session's stream, as events rather than bytes.
#[async_trait]
pub trait Subscription: Send {
    /// The next event, `None` when the session's stream closed.
    async fn next(&mut self) -> Result<Option<SessionEvent>>;

    /// The number to resume after, when a stream has to be reopened.
    fn last_id(&self) -> Option<u64>;
}

/// What the bridge needs from pots, and nothing more.
///
/// This is the contract a real pots session API has to meet. It is five methods because a
/// window needs five things: to make sure the session exists, to say something in it, to
/// hear what it does, to read what it did, and to know how to name it.
#[async_trait]
pub trait Sessions: Send + Sync {
    /// Make sure the session exists on the pots side, creating what is missing.
    ///
    /// Called before a prompt, so that a session with no messages yet is still a session
    /// the bot can be shown.
    async fn attach(&self, session: &Session) -> Result<()>;

    /// Say something in the session. What the bot does about it arrives on
    /// [`subscribe`](Self::subscribe), not in this answer.
    async fn send(&self, session: &Session, text: &str) -> Result<Sent>;

    /// Listen to the session from `after` on: `None` means "from now", which is what a
    /// prompt that is about to be sent wants.
    async fn subscribe(
        &self,
        session: &Session,
        after: Option<u64>,
    ) -> Result<Box<dyn Subscription>>;

    /// The session's conversation, oldest first, at most `limit` messages.
    async fn history(&self, session: &Session, limit: usize) -> Result<Vec<Message>>;
}

/// [`Sessions`] over the web channel's HTTP API: one session is one room.
#[derive(Debug, Clone)]
pub struct WebSessions {
    pots: Pots,
}

impl WebSessions {
    /// The sessions of the channel `pots` points at.
    pub fn new(pots: Pots) -> Self {
        Self { pots }
    }

    /// The client underneath, for `check`.
    pub fn pots(&self) -> &Pots {
        &self.pots
    }
}

#[async_trait]
impl Sessions for WebSessions {
    async fn attach(&self, session: &Session) -> Result<()> {
        self.pots
            .ensure_place(session.room())
            .await
            .with_context(|| format!("the room {} cannot be made", session.room()))?;
        Ok(())
    }

    async fn send(&self, session: &Session, text: &str) -> Result<Sent> {
        let posted = self
            .pots
            .send(session.room(), text, false)
            .await
            .with_context(|| format!("the prompt cannot be sent to {}", session.place()))?;
        Ok(Sent {
            at: posted.at,
            working: posted.working,
        })
    }

    async fn subscribe(
        &self,
        session: &Session,
        after: Option<u64>,
    ) -> Result<Box<dyn Subscription>> {
        let events = self
            .pots
            .stream(session.room(), after)
            .await
            .with_context(|| format!("the stream of {} cannot be opened", session.place()))?;
        Ok(Box::new(RoomSubscription { events }))
    }

    async fn history(&self, session: &Session, limit: usize) -> Result<Vec<Message>> {
        let messages = self
            .pots
            .history(session.room(), limit)
            .await
            .with_context(|| format!("the history of {} cannot be read", session.place()))?;
        Ok(messages
            .into_iter()
            .map(|message| Message {
                from_me: message.from_me,
                text: message.text,
                at: message.at,
            })
            .collect())
    }
}

/// A room's stream, translated from the channel's frames to a session's events.
struct RoomSubscription {
    events: pots::Events,
}

#[async_trait]
impl Subscription for RoomSubscription {
    async fn next(&mut self) -> Result<Option<SessionEvent>> {
        let Some(event) = self.events.next().await? else {
            return Ok(None);
        };
        Ok(Some(match event.frame {
            pots::Frame::Hello { working, newest, .. } => SessionEvent::Ready { working, newest },
            pots::Frame::Message(message) => SessionEvent::Message(Message {
                from_me: message.from_me,
                text: message.text,
                at: message.at,
            }),
            pots::Frame::Turn { kind, event } => SessionEvent::Turn {
                kind: TurnKind::from_word(&kind),
                data: event,
            },
            pots::Frame::Wake { event } => SessionEvent::Wake { data: event },
            pots::Frame::Answered { message, values } => SessionEvent::Other {
                kind: "answered".to_string(),
                data: serde_json::json!({ "message": message, "values": values }),
            },
            pots::Frame::Child { child } => SessionEvent::Other {
                kind: "child".to_string(),
                data: child,
            },
            pots::Frame::Other { kind, data } => SessionEvent::Other { kind, data },
        }))
    }

    fn last_id(&self) -> Option<u64> {
        self.events.last_id()
    }
}

/// The places a checkout can be read at, for `check`'s report: what a directory would be
/// called under each prefix, which is the one question that is confusing when it is wrong.
pub fn room_preview(prefix: &str, cwd: &Path) -> (String, PathBuf) {
    (room_for(prefix, cwd), cwd.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_becomes_a_stable_room_and_session() {
        let session = session_for("tsukuyomi", Path::new("/home/cappy/Projects/Foo Bar")).unwrap();
        assert_eq!(session.room(), "tsukuyomi-foo-bar");
        assert_eq!(session.place(), "web:#tsukuyomi-foo-bar");
        assert_eq!(session.id(), "pots:web:#tsukuyomi-foo-bar");
        // The id comes back as itself: `session/load` asks with what `session/new` answered.
        assert_eq!(
            Session::from_id(session.id()).unwrap(),
            session,
            "the id is the same session read back"
        );
        assert_eq!(Session::from_id("web:#tsukuyomi-foo-bar").unwrap(), session);
    }

    #[test]
    fn a_room_survives_the_rename_of_a_client() {
        // Two different clients on the same checkout are one conversation, because the
        // conversation belongs to the place and not to the window that opened it.
        let zed = session_for("tsukuyomi", Path::new("/srv/work/app")).unwrap();
        let other = session_for("tsukuyomi", Path::new("/srv/work/app")).unwrap();
        assert_eq!(zed, other);
    }

    #[test]
    fn a_room_name_is_a_name_the_channel_takes() {
        for (prefix, cwd) in [
            ("tsukuyomi", "/"),
            ("Tsukuyomi", "/home/x/UPPER_case dir"),
            ("a b", "/tmp/../weird -- name"),
            ("tsukuyomi", "relative"),
        ] {
            let room = room_for(prefix, Path::new(cwd));
            assert!(room_is_valid(&room), "{cwd} became {room}, which the channel refuses");
            assert!(room.len() <= MAX_ROOM);
        }
        assert_eq!(room_for("tsukuyomi", Path::new("/")), "tsukuyomi-root");
    }

    #[test]
    fn a_room_that_is_too_long_is_cut_not_truncated_into_an_invalid_name() {
        let cwd = format!("/x/{}", "a".repeat(200));
        let room = room_for("tsukuyomi", Path::new(&cwd));
        assert!(room.len() <= MAX_ROOM, "{room}");
        assert!(room_is_valid(&room), "{room}");
    }

    #[test]
    fn an_id_that_is_not_a_session_is_refused() {
        for id in ["", "web:#", "pots:", "other:x", "pots:web:#NOT A ROOM"] {
            assert!(Session::from_id(id).is_err(), "{id} was accepted");
        }
    }

    #[test]
    fn the_turns_words_are_the_ones_the_bus_uses() {
        assert_eq!(TurnKind::from_word("start"), TurnKind::Start);
        assert_eq!(TurnKind::from_word("end"), TurnKind::End);
        assert_eq!(TurnKind::from_word("result"), TurnKind::Result);
        assert_eq!(
            TurnKind::from_word("usage"),
            TurnKind::Other("usage".to_string())
        );
    }
}
