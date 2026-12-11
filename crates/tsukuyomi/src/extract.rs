//! After a turn the bot answered, a model reads back what was said and files the facts the
//! bot did not save itself.
//!
//! The bot's own `remember` is the path: it keeps what it decides matters. This is the
//! backstop for what it overlooked, as pots' dream is for a capture it did not make. It costs
//! one model call per answered turn, which is why it is off unless `[memory].extract` names a
//! model — a cheap one is enough, the work is reading, not reasoning.
//!
//! The answer is schema-constrained (`CompletionRequest::output_schema`), rig's extractor
//! pattern: a JSON object of facts, which is parsed into `remember` calls. A fact the store
//! already holds is not kept twice, because `remember` checks its text first. A failed
//! extraction changes nothing about the turn: it is a backstop, and it says so in the log.

use std::sync::Arc;

use rig_core::completion::{AssistantContent, CompletionRequest};
use schemars::{JsonSchema, schema_for};
use serde::Deserialize;
use tokio::sync::Notify;
use tsukuyomi_core::{Error, Model, ModelReply, Result};
use tsukuyomi_store::Memories;

use crate::memory::{FACT_CHARS, KINDS};
use crate::text::cut;

/// What the extractor is asked, and the shape of the answer.
const SYSTEM: &str = "You keep the memory of a bot that works with people in chat. You are given what was \
                     said in one conversation, then what the bot replied. Answer with what is worth \
                     remembering later and that the reply did not already save: who someone is, what \
                     they prefer, what was decided, what was learned, what is being worked on. One \
                     short sentence per fact, standing on its own, in the language it was said in. \
                     Leave out chatter, questions and anything stale tomorrow; an empty list is the \
                     usual answer.";

/// More than this from one turn is a model padding, and every one costs a record.
const MAX_FACTS: usize = 8;

/// The answer: the facts one turn is worth.
#[derive(Debug, Deserialize, JsonSchema)]
struct Extracted {
    /// What is worth remembering later, that the bot's reply did not already save.
    facts: Vec<Fact>,
}

/// One fact, as the model files it.
#[derive(Debug, Deserialize, JsonSchema)]
struct Fact {
    /// One sentence that stands on its own.
    text: String,
    /// What kind of thing it is: one of identity, preference, goal, project, decision,
    /// technical, relationship, routine, lesson, work, fact.
    #[serde(default)]
    kind: Option<String>,
    /// The address of the person it is about, copied from the conversation, when it is
    /// about someone: `discord:@254542844197470209`.
    #[serde(default)]
    about: Option<String>,
    /// Whether these are the person's own words rather than a summary of them.
    #[serde(default)]
    quoted: bool,
}

/// The extraction pass, over one model and one store.
pub struct Extractor {
    /// The model that reads the exchange back.
    model: Arc<dyn Model>,
    memories: Memories,
    /// Tells the embedding sweep that new memory was written.
    written: Option<Arc<Notify>>,
    /// `<profile>/<model>`, for log lines.
    name: String,
}

impl Extractor {
    /// An extractor reading with `model`, writing to `memories`, and waking the sweep that
    /// embeds them.
    pub fn new(
        model: Arc<dyn Model>,
        memories: Memories,
        written: Option<Arc<Notify>>,
        name: String,
    ) -> Self {
        Self {
            model,
            memories,
            written,
            name,
        }
    }

    /// Read `exchange` — what was said, then what the bot replied — and keep what it says.
    /// Answers how many facts were kept; every failure is logged, never raised, because the
    /// turn has already been answered.
    pub async fn run(&self, context: &str, exchange: &str) -> usize {
        let facts = match self.extract(exchange).await {
            Ok(facts) => facts,
            Err(error) => {
                tracing::warn!(
                    %context,
                    model = %self.name,
                    %error,
                    "the extraction pass failed; the turn stands"
                );
                return 0;
            }
        };
        let mut kept = 0;
        for fact in facts.iter().take(MAX_FACTS) {
            let text = cut(fact.text.trim(), FACT_CHARS);
            if text.is_empty() {
                continue;
            }
            // A kind the schema allows and the store knows; anything else is a fact.
            let kind = fact
                .kind
                .as_deref()
                .filter(|kind| KINDS.contains(kind))
                .unwrap_or("fact");
            match self
                .memories
                .remember(&text, kind, fact.quoted, fact.about.as_deref())
                .await
            {
                Ok(_) => kept += 1,
                Err(error) => {
                    tracing::warn!(%context, %error, model = %self.name, "a fact was not kept")
                }
            }
        }
        if kept > 0
            && let Some(written) = &self.written
        {
            written.notify_one();
        }
        tracing::info!(
            %context,
            model = %self.name,
            found = facts.len(),
            kept,
            "the extraction pass read the turn"
        );
        kept
    }

    /// One call: the exchange, and the facts as a schema-constrained answer.
    async fn extract(&self, exchange: &str) -> Result<Vec<Fact>> {
        let request = CompletionRequest::new(exchange.to_string())
            .preamble(SYSTEM)
            .output_schema(schema_for!(Extracted));
        let reply = self.model.complete(request).await?;
        let text = said(&reply);
        let body = object(&text).ok_or_else(|| {
            Error::Model(format!(
                "the extraction answered no JSON object: {}",
                cut(text.trim(), 300)
            ))
        })?;
        serde_json::from_str::<Extracted>(body)
            .map(|extracted| extracted.facts)
            .map_err(|error| {
                Error::Model(format!(
                    "the extraction answered {error}: {}",
                    cut(body, 300)
                ))
            })
    }
}

/// What a reply said, its text pieces in order.
fn said(reply: &ModelReply) -> String {
    reply
        .content
        .iter()
        .filter_map(|content| match content {
            AssistantContent::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect()
}

/// The JSON object in `text`: a model that fences its answer still answers.
fn object(text: &str) -> Option<&str> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    (start < end).then(|| &text[start..=end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_object_is_found_in_a_fenced_answer() {
        assert_eq!(object("no facts"), None);
        assert_eq!(
            object("```json\n{\"facts\": []}\n```"),
            Some("{\"facts\": []}")
        );
        assert_eq!(object("{\"facts\": []} and more"), Some("{\"facts\": []}"));
    }

    #[test]
    fn a_fact_the_schema_does_not_know_is_a_fact() {
        let facts: Extracted = serde_json::from_str(
            r#"{"facts":[{"text":"Cappy deploys from release.","kind":"vibe"},
                          {"text":"Cappy is the deployer.","kind":"identity"}]}"#,
        )
        .expect("the schema's own shape");
        let kinds: Vec<&str> = facts
            .facts
            .iter()
            .map(|fact| {
                fact.kind
                    .as_deref()
                    .filter(|kind| KINDS.contains(kind))
                    .unwrap_or("fact")
            })
            .collect();
        assert_eq!(kinds, ["fact", "identity"]);
    }
}
