//! The terminal: one person, one context, stdin in and stdout out.
//!
//! The first platform and the simplest: the context is the user's name, so the conversation
//! is `terminal:<user>`, and an answer is one line on stdout.

use std::sync::{Arc, Mutex};

use a2a::SendMessageResponse;
use a2a_server::RequestHandler;
use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::task::JoinSet;

use super::{Error, Platform, Seen, Stop, request, stopped};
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
    fn name(&self) -> &str {
        "terminal"
    }

    /// The terminal has one person, so `send` can only be to them: a line on stdout.
    async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
        if to != self.user {
            return Err(format!("the terminal has only `terminal:{}`", self.user).into());
        }
        println!("{to}> {text}");
        Ok(format!("{to}/{}", uuid::Uuid::now_v7()))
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
            let request = request(&self.user, &from, text);
            sends.spawn(async move {
                let params = a2a_server::ServiceParams::new();
                match wire.send_message(&params, request).await {
                    Ok(SendMessageResponse::Message(answer)) => {
                        let first = seen
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .first(&answer.message_id);
                        let text = answer.text().unwrap_or_default();
                        // A terminal's stdout *is* its wire: this is the answer, not a log.
                        if first && !text.trim().is_empty() {
                            println!(
                                "{}> {text}",
                                answer.context_id.as_deref().unwrap_or_default()
                            );
                        }
                    }
                    Ok(SendMessageResponse::Task(task)) => {
                        tracing::warn!(task = %task.id, "the terminal was answered with a task");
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
