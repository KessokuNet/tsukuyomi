//! The other end of the bot: where arrivals come from, and where answers go.
//!
//! A **messenger** is one surface — a Discord connection, a terminal, the A2A endpoint, the
//! web page — and it is a backend in the plain sense: it is the thing the bot is plugged
//! into. Two halves, one trait:
//!
//! * [`Messenger::listen`] reads the surface and hands each arrival to the runtime's
//!   [`Inbox`], addressed by context. A messenger never runs a turn and never touches the
//!   store; it only knows how to read its own connection and how to name what it reads.
//! * [`Speaker::say`] renders an answer back into it. That half is separate because a turn
//!   needs to speak and nothing else, which is what keeps the loop testable without a
//!   connection (see `tests/turn.rs`).
//!
//! Listeners scale with **surfaces**, not with conversations: one Discord gateway carries
//! every channel the bot is in, and routing an arrival to its context is the hub's job. That
//! is why this trait has no method for "a channel" — a messenger is one connection, and a
//! context is a name inside it.
//!
//! [`Terminal`] is the first implementation and the dummy one: stdin is the surface, the
//! context is `terminal:<user>`, and an answer is one line on stdout.

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;

use crate::agent::Speaker;
use crate::channels::{Arrival, ContextId, TurnError};

/// One arrival, addressed: what a messenger hands the runtime.
#[derive(Debug, Clone)]
pub struct Delivery {
    /// The conversation it belongs to.
    pub context: ContextId,
    /// What arrived.
    pub arrival: Arrival,
}

/// The runtime's door, shared by every messenger.
///
/// Bounded on purpose: a surface that reads faster than turns finish waits here rather than
/// growing a queue in memory, and the waiting is per surface instead of per conversation.
pub type Inbox = mpsc::Sender<Delivery>;

/// A surface the bot is plugged into.
#[async_trait]
pub trait Messenger: Speaker {
    /// What this surface is called, for logs and for telling two of them apart.
    fn name(&self) -> &str;

    /// Read the surface until it closes, handing every arrival to `inbox`.
    ///
    /// Returning `Ok` means the surface closed, not that the bot is done: the runtime closes
    /// its inbox and lets the turns already running finish.
    async fn listen(&self, inbox: Inbox) -> Result<(), TurnError>;
}

/// The terminal: one person, one conversation, stdin in and stdout out.
pub struct Terminal {
    user: String,
}

impl Terminal {
    /// A terminal for `user`, who is named in the context id and nowhere else.
    pub fn new(user: impl Into<String>) -> Self {
        Self { user: user.into() }
    }

    /// The context every line from this terminal arrives in.
    pub fn context(&self) -> ContextId {
        ContextId::new(format!("terminal:{}", self.user))
    }
}

#[async_trait]
impl Speaker for Terminal {
    async fn say(&self, context: &ContextId, text: &str) -> Result<(), TurnError> {
        // A terminal's stdout *is* its wire: this is the answer, not a diagnostic.
        println!("{context}> {text}");
        Ok(())
    }
}

#[async_trait]
impl Messenger for Terminal {
    fn name(&self) -> &str {
        "terminal"
    }

    async fn listen(&self, inbox: Inbox) -> Result<(), TurnError> {
        let context = self.context();
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            let Some(line) = lines.next_line().await? else {
                return Ok(());
            };
            let text = line.trim();
            if text.is_empty() {
                continue;
            }
            let delivery = Delivery {
                context: context.clone(),
                arrival: Arrival::say(text).by(format!("terminal:{}", self.user)),
            };
            // A closed inbox means the runtime is shutting down, so there is nobody left to
            // read: stop reading rather than report a failure.
            if inbox.send(delivery).await.is_err() {
                return Ok(());
            }
        }
    }
}
