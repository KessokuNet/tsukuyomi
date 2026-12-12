//! After a turn the bot answered, a model reads back what was said and files the facts the
//! bot did not save itself.
//!
//! The bot's own `remember` is the path: it keeps what it decides matters. This is the
//! backstop for what it overlooked, as the dream pass is for a capture it did not make. It costs
//! one model call per answered turn, which is why it is off unless `[memory].extract` names a
//! model — a cheap one is enough, the work is reading, not reasoning.
//!
//! The answer is schema-constrained (`CompletionRequest::output_schema`), rig's extractor
//! pattern: a JSON object of facts, which is parsed into `remember` calls. A fact the store
//! already holds is not kept twice, because `remember` checks its text first. A failed
//! extraction changes nothing about the turn: it is a backstop, and it says so in the log.

use std::sync::Arc;
use std::time::Duration;

use rig_core::completion::{AssistantContent, CompletionRequest};
use schemars::{JsonSchema, schema_for};
use serde::Deserialize;
use tokio::sync::{Notify, watch};
use tsukuyomi_core::{Error, Model, ModelReply, Result};
use tsukuyomi_store::Memories;
use tsukuyomi_store::sweep::{Said, Sweep};

use crate::memory::{FACT_CHARS, KINDS};
use crate::text::cut;

/// The name of the sweep's high-water mark (`sweep:extract`).
pub const PASS: &str = "extract";
/// How many transcript lines one pass reads. A backlog is worked off a window at a time, so a
/// long silence between passes cannot turn into one enormous request.
const WINDOW: usize = 200;
/// How much of one conversation a pass sends. The newest lines are kept: they are what the
/// bot has not thought about yet.
const EXCHANGE_CHARS: usize = 8_000;

/// What the extractor is asked, and the shape of the answer.
const SYSTEM: &str = "You keep the memory of a bot that works with people in chat. You are given a \
                     stretch of one conversation, each line marked with who said it. Answer with \
                     what is worth remembering later and that the bot has not already saved: who \
                     someone is, what they prefer, what was decided, what was learned, what is \
                     being worked on. One short sentence per fact, standing on its own, in the \
                     language it was said in. Leave out chatter, questions and anything stale \
                     tomorrow; an empty list is the usual answer.";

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

    /// Read `exchange` — a stretch of one conversation — and keep what it says.
    ///
    /// Answers how many facts were kept. Errors are the caller's: the sweep that runs this
    /// decides whether a failure means "try this window again" or "move on", and the turn
    /// that wrote the words has long finished.
    pub async fn run(&self, context: &str, exchange: &str) -> Result<usize> {
        let facts = self.extract(exchange).await?;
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
            "the extraction pass read a conversation"
        );
        Ok(kept)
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

/// Keep the memory up to date in the background: every `every`, read the transcript written
/// since the last look and file what it says.
///
/// This is a sweep rather than a step of the turn for one reason: a turn is something a person
/// is waiting on, and what is worth remembering is not urgent. It also means a busy
/// conversation and a quiet one cost the same, and that a process which restarts often still
/// catches up — the mark is a row, not a variable.
///
/// A window that fails is not advanced, so the next pass reads it again; a window that
/// succeeds moves the mark past everything it read.
pub async fn sweep(
    extractor: Arc<Extractor>,
    sweep: Sweep,
    every: Duration,
    mut stopping: watch::Receiver<bool>,
) {
    loop {
        match pass(&extractor, &sweep).await {
            Ok(0) => {}
            Ok(kept) => tracing::info!(kept, "the extraction sweep kept facts"),
            Err(error) => {
                tracing::warn!(%error, "the extraction sweep failed; the window will be retried")
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(every) => {}
            _ = stopping.changed() => break,
        }
    }
}

/// One window: what was written since the mark, grouped by conversation.
async fn pass(extractor: &Extractor, sweep: &Sweep) -> Result<usize> {
    let since = sweep.watermark(PASS).await?;
    let entries = sweep.since(since, WINDOW).await?;
    let Some(newest) = entries.last().map(|entry| entry.at) else {
        return Ok(0);
    };
    let mut kept = 0;
    for (conversation, lines) in conversations(&entries) {
        kept += extractor.run(&conversation, &exchange(&lines)).await?;
    }
    // Only now: a window that failed above is read again next time.
    sweep.advance(PASS, newest).await?;
    Ok(kept)
}

/// `entries` grouped by conversation, in the order each conversation first appears, with its
/// lines in time order.
fn conversations(entries: &[Said]) -> Vec<(String, Vec<&Said>)> {
    let mut grouped: Vec<(String, Vec<&Said>)> = Vec::new();
    for entry in entries {
        match grouped
            .iter_mut()
            .find(|(conversation, _)| *conversation == entry.conversation)
        {
            Some((_, lines)) => lines.push(entry),
            None => grouped.push((entry.conversation.clone(), vec![entry])),
        }
    }
    grouped
}

/// One conversation's lines as the model reads them, the newest kept when there are more than
/// `EXCHANGE_CHARS` of them.
fn exchange(lines: &[&Said]) -> String {
    let mut kept: Vec<String> = Vec::new();
    let mut used = 0;
    for line in lines.iter().rev() {
        let text = format!("[{}] {}", line.role, line.text.trim());
        if used + text.chars().count() + 1 > EXCHANGE_CHARS && !kept.is_empty() {
            break;
        }
        used += text.chars().count() + 1;
        kept.push(text);
    }
    kept.reverse();
    kept.join("\n")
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

    fn said(conversation: &str, role: &str, text: &str, at: &str) -> Said {
        Said {
            conversation: conversation.to_string(),
            role: role.to_string(),
            text: text.to_string(),
            at: at.parse().expect("a time"),
        }
    }

    #[test]
    fn a_window_is_read_one_conversation_at_a_time() {
        let entries = vec![
            said("discord:#1", "user", "we deploy from release", "2026-12-11T12:00:00Z"),
            said("discord:#2", "user", "other room", "2026-12-11T12:00:01Z"),
            said("discord:#1", "assistant", "noted", "2026-12-11T12:00:02Z"),
        ];
        let grouped = conversations(&entries);
        assert_eq!(grouped.len(), 2, "{grouped:?}");
        assert_eq!(grouped[0].0, "discord:#1");
        assert_eq!(grouped[0].1.len(), 2, "both of its lines, in order");
        assert_eq!(grouped[1].0, "discord:#2");
    }

    #[test]
    fn a_long_window_keeps_its_newest_lines() {
        let lines: Vec<Said> = (0..400)
            .map(|n| {
                said(
                    "discord:#1",
                    "user",
                    &format!("line {n} {}", "x".repeat(40)),
                    "2026-12-11T12:00:00Z",
                )
            })
            .collect();
        let refs: Vec<&Said> = lines.iter().collect();
        let exchange = exchange(&refs);
        assert!(exchange.chars().count() <= EXCHANGE_CHARS + 64, "{}", exchange.len());
        assert!(exchange.contains("line 399"), "the newest is kept");
        assert!(!exchange.contains("line 0 "), "the oldest is what goes");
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
