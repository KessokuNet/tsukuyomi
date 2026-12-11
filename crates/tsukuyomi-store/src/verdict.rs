//! The judge's verdicts, one row per message (database/schema/0009_verdict.surql).
//!
//! The store keeps the two numbers and who gave them; what they mean is the gate's.

use serde_json::Value;

use crate::memory::{Memories, reason};
use tsukuyomi_core::{Error, Result};

/// A verdict the store kept: the two probabilities and the judge that gave them.
#[derive(Debug, Clone, PartialEq)]
pub struct Kept {
    /// That the message is about the bot, or addressed to it.
    pub related: f64,
    /// That the bot needs to respond.
    pub respond: f64,
    /// Which judge answered.
    pub model: String,
}

impl Memories {
    /// The verdict kept for each of `messages` in `conversation`, in order; `None` for one
    /// the judge has not answered.
    pub async fn verdicts(
        &self,
        conversation: &str,
        messages: &[String],
    ) -> Result<Vec<Option<Kept>>> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let answers = self
            .sql(
                "RETURN $messages.map(|$m| \
                 type::record('verdict', [$conversation, $m]).{related, respond, model});",
                &[
                    ("conversation".into(), Value::String(conversation.into())),
                    ("messages".into(), serde_json::json!(messages)),
                ],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the verdicts were not read: {}",
                reason(answer)
            )));
        }
        let rows = answer.result.as_array().cloned().unwrap_or_default();
        Ok(messages
            .iter()
            .enumerate()
            .map(|(index, _)| rows.get(index).and_then(kept))
            .collect())
    }

    /// Keep `verdict` for each of `messages` in `conversation`, over any it had.
    pub async fn keep_verdicts(
        &self,
        conversation: &str,
        messages: &[String],
        verdict: &Kept,
    ) -> Result<()> {
        if messages.is_empty() {
            return Ok(());
        }
        let answers = self
            .sql(
                "FOR $m IN $messages { \
                 UPSERT type::record('verdict', [$conversation, $m]) \
                 SET related = $related, respond = $respond, model = $model, at = time::now(); };",
                &[
                    ("conversation".into(), Value::String(conversation.into())),
                    ("messages".into(), serde_json::json!(messages)),
                    ("related".into(), serde_json::json!(verdict.related)),
                    ("respond".into(), serde_json::json!(verdict.respond)),
                    ("model".into(), Value::String(verdict.model.clone())),
                ],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the verdicts were not kept: {}",
                reason(failed)
            )));
        }
        Ok(())
    }
}

/// A row as a [`Kept`], or `None` for a record that is not there.
fn kept(row: &Value) -> Option<Kept> {
    Some(Kept {
        related: row.get("related")?.as_f64()?,
        respond: row.get("respond")?.as_f64()?,
        model: row.get("model")?.as_str()?.to_string(),
    })
}
