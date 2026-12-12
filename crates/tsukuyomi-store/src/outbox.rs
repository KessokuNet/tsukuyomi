//! Sends, as rows: written before the platform is called, settled by its
//! answer (database/schema/0017_outbox.surql).
//!
//! The id is minted here, before any platform sees the text — a send's ULID
//! (decision 7) — so the row precedes the act it records. `pending` at
//! process start means interrupted mid-send: [`Memories::settle_interrupted`]
//! settles those to `failed` with that said, never resending on a guess.

use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::memory::{Memories, reason};

/// One send attempt, as the outbox keeps it.
#[derive(Debug, Clone, PartialEq)]
pub struct Send {
    /// `outbox:<ulid>`.
    pub id: String,
    /// The full address it went to, such as `discord:#123`.
    pub place: String,
    /// The platform that was asked.
    pub platform: String,
    /// The address within the platform.
    pub to: String,
    /// What was said.
    pub text: String,
    /// `pending`, `sent` or `failed`.
    pub state: String,
    /// The address the platform answered with, when sent.
    pub result: Option<String>,
    /// Why it failed, when it did.
    pub error: Option<String>,
}

impl Memories {
    /// Record a send that is about to happen, and answer its id.
    ///
    /// Called before the platform is asked, so a crash after this line
    /// leaves a `pending` row a later sweep can name as interrupted.
    pub async fn record_send(
        &self,
        place: &str,
        platform: &str,
        to: &str,
        text: &str,
    ) -> Result<String> {
        let id = ulid::Ulid::new().to_string();
        let answers = self
            .sql(
                "CREATE type::record('outbox', $id) CONTENT { \
                   place: $place, platform: $platform, to: $to, text: $text, \
                   state: 'pending', at: time::now() \
                 } RETURN NONE;",
                &[
                    ("id".into(), Value::String(id.clone())),
                    ("place".into(), Value::String(place.into())),
                    ("platform".into(), Value::String(platform.into())),
                    ("to".into(), Value::String(to.into())),
                    ("text".into(), Value::String(text.into())),
                ],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the send was not recorded: {}",
                reason(failed)
            )));
        }
        Ok(format!("outbox:{id}"))
    }

    /// Settle send `id` as sent, with the address the platform answered.
    pub async fn mark_sent(&self, id: &str, result: &str) -> Result<()> {
        self.settle(id, "sent", Some(result), None).await
    }

    /// Settle send `id` as failed, with why.
    pub async fn mark_failed(&self, id: &str, error: &str) -> Result<()> {
        self.settle(id, "failed", None, Some(error)).await
    }

    async fn settle(
        &self,
        id: &str,
        state: &str,
        result: Option<&str>,
        error: Option<&str>,
    ) -> Result<()> {
        let key = id
            .strip_prefix("outbox:")
            .ok_or_else(|| Error::Tool(format!("`{id}` is not an outbox id")))?;
        let mut vars = vec![
            ("id".into(), Value::String(key.into())),
            ("state".into(), Value::String(state.into())),
        ];
        let fields = match (result, error) {
            (Some(result), _) => {
                vars.push(("result".into(), Value::String(result.into())));
                "result = $result"
            }
            (_, Some(error)) => {
                vars.push(("error".into(), Value::String(error.into())));
                "error = $error"
            }
            _ => "state = $state",
        };
        let answers = self
            .sql(
                &format!(
                    "UPDATE type::record('outbox', $id) SET state = $state, {fields}, \
                     finished_at = time::now() WHERE state = 'pending' RETURN NONE;"
                ),
                &vars,
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the send's end was not kept: {}",
                reason(failed)
            )));
        }
        Ok(())
    }

    /// The sends still pending, oldest first.
    pub async fn pending_sends(&self) -> Result<Vec<Send>> {
        let answers = self
            .sql(
                "SELECT <string> id AS id, place, platform, to, text, state, result, error \
                 FROM outbox WHERE state = 'pending' ORDER BY at;",
                &[],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the pending sends were not read: {}",
                reason(answer)
            )));
        }
        let mut sends = Vec::new();
        for row in answer.result.as_array().map(|rows| rows.iter().collect::<Vec<_>>()).unwrap_or_default() {
            let id = row.get("id").and_then(Value::as_str).ok_or_else(|| {
                Error::Store(format!("an outbox row has no id: {row}"))
            })?;
            let place = row.get("place").and_then(Value::as_str).ok_or_else(|| {
                Error::Store(format!("outbox row {id} has no place: {row}"))
            })?;
            sends.push(Send {
                id: id.to_string(),
                place: place.to_string(),
                platform: row.get("platform").and_then(Value::as_str).unwrap_or_default().to_string(),
                to: row.get("to").and_then(Value::as_str).unwrap_or_default().to_string(),
                text: row.get("text").and_then(Value::as_str).unwrap_or_default().to_string(),
                state: row.get("state").and_then(Value::as_str).unwrap_or("pending").to_string(),
                result: row.get("result").and_then(Value::as_str).map(str::to_string),
                error: row.get("error").and_then(Value::as_str).map(str::to_string),
            });
        }
        Ok(sends)
    }

    /// Settle every still-pending send as interrupted by a restart, and
    /// answer how many there were.
    ///
    /// Called once at startup. An interrupted send may or may not have
    /// reached its platform; the row says so, and nothing is resent.
    pub async fn settle_interrupted(&self) -> Result<usize> {
        let pending = self.pending_sends().await?;
        for send in &pending {
            self.mark_failed(
                &send.id,
                "interrupted by a restart; the send may or may not have been sent",
            )
            .await?;
        }
        Ok(pending.len())
    }
}
