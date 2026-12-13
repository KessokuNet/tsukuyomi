//! The terminal: one person, one context, stdin in and stdout out.
//!
//! The first platform and the simplest: the context is the user's name, so the conversation
//! is `terminal:<user>`, and an answer is one line on stdout.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::task::JoinSet;

use super::{Error, Platform, Seen, Stop, incoming_text, stopped};
use crate::wire::Wire;

/// The terminal, for one user.
pub struct Terminal {
    user: String,
}

impl Terminal {
    /// A terminal for `user`, who is the context and the sender.
    pub fn new(user: impl Into<String>) -> Self {
        Self { user: user.into() }
    }
}

#[async_trait]
impl Platform for Terminal {
    fn name(&self) -> &'static str {
        "terminal"
    }

    fn posts_progress(&self) -> bool {
        true
    }

    /// The terminal has one person, so `send` can only be to them: a line on stdout.
    async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
        if to != self.user {
            return Err(format!("the terminal has only `terminal:{}`", self.user).into());
        }
        println!("{to}> {text}");
        Ok(format!("{to}/{}", crate::id()))
    }

    async fn run(&self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        let from = format!("terminal:{}", self.user);
        let seen = Arc::new(Mutex::new(Seen::default()));
        let mut sends = JoinSet::new();
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            let line = tokio::select! {
                () = stopped(&mut stop) => break,
                line = lines.next_line() => line?,
            };
            let Some(line) = line else { break };
            let text = line.trim();
            if text.is_empty() {
                continue;
            }
            let (wire, seen) = (Arc::clone(&wire), Arc::clone(&seen));
            let message = incoming_text(&from, text);
            let user = self.user.clone();
            sends.spawn(async move {
                match wire.deliver(&user, message).await {
                    Ok(answer) => {
                        let first = seen
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .first(&answer.message_id);
                        let text = answer.text().unwrap_or_default();
                        // A terminal's stdout *is* its wire: this is the answer, not a log.
                        // An answer that says nothing — empty, or exactly `NO_REPLY` —
                        // prints nothing.
                        if first && !crate::channels::says_nothing(text) {
                            println!(
                                "{}> {text}",
                                answer.context_id.as_deref().unwrap_or_default()
                            );
                        }
                    }
                    Err(error) => tracing::error!(%error, "a message was not answered"),
                }
            });
        }
        // Every message already sent is still owed its answer.
        while sends.join_next().await.is_some() {}
        Ok(())
    }
}
