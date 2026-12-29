//! The `read_context` tool: another conversation's recent transcript, read directly.
//!
//! A `WakeTools`/`FormTools`-shaped wrapper: its own `read_context` name is
//! intercepted and everything else delegates to the host under it. The seam
//! is the loop's own [`RunStore::load`] keyed by conversation id — which for
//! every platform here *is* the place address (`discord:#123`, …), the same
//! opaque string `send` and `wake` take — so reading a place needs no new
//! table and no platform knowledge: the stored transcript is already there,
//! written by the turn that ran in it.
//!
//! What is rendered follows the judge's stored lines
//! ([`crate::agent::stored_line`]): a person's words and the bot's own, a
//! system preamble or a tool call with no words beside it is not a line
//! anyone in that chat said, so it is not shown. The transcript knows no
//! per-sender address, so a person's line is labelled `person` (whoever it
//! was rides in the text the surface stored) and the bot's by its name.
//!
//! Unknown is an error, not an empty success: `load` answers an empty
//! stored pair for a place that was never heard of, and an empty answer
//! would read to the model as "said nothing", which is a different thing
//! from "there is no such conversation".

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use const_format::concatcp;
use serde_json::Value;
use tsukuyomi_core::{Error, Result, RunStore, ToolDef, ToolHost};

use crate::agent::stored_line;
use crate::text::cut;

/// How many recent messages `read_context` gives unless asked.
const DEFAULT_LIMIT: usize = 20;
/// The most messages one read gives, however it is asked.
const MAX_LIMIT: usize = 100;
/// The most characters of rendered transcript one read gives: the same
/// bound a `memory_sql` answer carries (`memory.rs`), so a conversation
/// pasted whole, or one enormous message in it, cannot flood a turn.
/// Oldest lines fall off first; the newest is what was asked for.
const MAX_CHARS: usize = 8_000;
/// How long the store may take to answer before the read refuses: the
/// bound a memory tool waits on the database (`bot.rs`'s `MEMORY_WAIT`).
const WAIT: Duration = Duration::from_secs(10);

/// The `read_context` tool, beside every tool `tools` serves.
pub struct ContextTools {
    store: Arc<dyn RunStore>,
    tools: Arc<dyn ToolHost>,
    /// What the bot is called, labelling its own lines in another place.
    bot: String,
}

impl ContextTools {
    /// The `read_context` tool over the conversations `store` keeps, beside
    /// `tools`; the bot's own lines are labelled `bot`.
    pub fn new(store: Arc<dyn RunStore>, tools: Arc<dyn ToolHost>, bot: impl Into<String>) -> Self {
        Self {
            store,
            tools,
            bot: bot.into(),
        }
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["read_context"];

    /// The tool, as the model sees it, as data: a const description and a
    /// const schema, not string building. The limits interpolate from
    /// the consts that enforce them (`concatcp!`, no runtime formatting).
    const DESCRIPTION: &str = concatcp!(
        "Read another conversation's recent transcript, oldest first, instead of only this one's: what was said in a different place. \
         place: that conversation's address, copied as addresses are given (`discord:#123`). \
         limit: how many recent messages, ",
        DEFAULT_LIMIT,
        " by default, at most ",
        MAX_LIMIT,
        ". Each line is labelled with who said it, so far as the stored transcript knows: a person's, or yours. \
         A place with no stored conversation is an error, not an empty answer."
    );
    const SCHEMA: &str = r#"{"type":"object","properties":{"place":{"type":"string"},"context":{"type":"string"},"limit":{"type":"integer"}},"required":["place"]}"#;

    fn definition() -> ToolDef {
        ToolDef::new(
            "read_context",
            Self::DESCRIPTION,
            serde_json::from_str(Self::SCHEMA).expect("the read_context schema is static JSON"),
        )
    }

    /// `read_context`: the last `limit` lines of the conversation at `place`.
    #[tracing::instrument(name = "tool.read_context", level = "debug", skip_all, fields(place))]
    async fn read_context(&self, arguments: &Value) -> Result<Value> {
        let place = place_of(arguments)?;
        let span = tracing::Span::current();
        span.record("place", place);
        let limit = limit_of(arguments);
        let stored = tokio::time::timeout(WAIT, self.store.load(place))
            .await
            .map_err(|_| {
                Error::Tool(format!(
                    "the store did not answer for {place} in {}s; this says nothing about what it holds",
                    WAIT.as_secs()
                ))
            })?
            .map_err(|error| unanswered(place, error))?;
        // A turn still in flight holds its own transcript in the checkpoint:
        // a child task's work in progress is read from there, before its
        // messages become entries.
        let mut messages = stored.messages;
        if let Some(run) = &stored.run {
            messages.extend(run.messages());
        }
        let now = chrono::Utc::now();
        let mut lines: Vec<String> = messages
            .iter()
            .filter_map(|message| stored_line(message, &self.bot, now))
            .map(|line| {
                let who = line
                    .author
                    .or(line.author_is)
                    .unwrap_or_else(|| "person".to_string());
                format!("{who}: {}", line.text)
            })
            .collect();
        if lines.is_empty() {
            return Err(Error::Tool(format!(
                "There is no conversation at {place} with anything stored to read: unknown place, or nothing was said there yet."
            )));
        }
        let mut omitted = lines.len().saturating_sub(limit);
        if omitted > 0 {
            lines.drain(..omitted);
        }
        // The newest lines are the ones asked for: past the character bound,
        // the oldest of the shown fall off, and the omission says so.
        let mut total: usize = lines.iter().map(|line| line.chars().count() + 1).sum();
        while lines.len() > 1 && total > MAX_CHARS {
            let dropped = lines.remove(0);
            total -= dropped.chars().count() + 1;
            omitted += 1;
        }
        let shown = lines.len();
        let mut body = lines.join("\n");
        if body.chars().count() > MAX_CHARS {
            body = cut(&body, MAX_CHARS);
        }
        let note = if omitted > 0 {
            format!("\n({omitted} earlier message(s) not shown: the limit or the size bound.)")
        } else {
            String::new()
        };
        Ok(Value::String(format!(
            "Recent messages from {place} ({shown} shown, oldest first):\n{body}{note}",
            shown = shown,
        )))
    }
}

#[async_trait]
impl ToolHost for ContextTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.tools.definitions().await?;
        definitions.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        definitions.push(Self::definition());
        Ok(definitions)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        match name {
            "read_context" => self.read_context(arguments).await,
            other => self.tools.execute(other, arguments).await,
        }
    }
}

/// `place` from `arguments` — the address every other tool here takes — or
/// `context` for a model that reaches for this tool's own name's noun.
fn place_of(arguments: &Value) -> Result<&str> {
    ["place", "context"]
        .iter()
        .find_map(|key| optional(arguments, key))
        .ok_or_else(|| {
            Error::Tool(
                "`place` is required: the conversation's address, such as `discord:#123`".into(),
            )
        })
}

/// `limit` from `arguments`, clamped to what one read may give.
fn limit_of(arguments: &Value) -> usize {
    let asked = arguments.get("limit").and_then(Value::as_i64).or_else(|| {
        arguments
            .get("limit")
            .and_then(Value::as_u64)
            .map(|n| i64::try_from(n).unwrap_or(i64::MAX))
    });
    asked.map_or(DEFAULT_LIMIT, |n| n.clamp(1, MAX_LIMIT as i64) as usize)
}

/// A store error as the model should read it: the database did not answer,
/// which says nothing about what it holds (the memory tools' rule).
fn unanswered(place: &str, error: Error) -> Error {
    match error {
        Error::Tool(why) => Error::Tool(why),
        other => Error::Tool(format!(
            "the store did not answer for {place} ({other}); this says nothing about what it holds"
        )),
    }
}

/// The string argument `key`, when it is there and not blank.
fn optional<'a>(arguments: &'a Value, key: &str) -> Option<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use rig_core::completion::message::{AssistantContent, Message as RigMessage, UserContent};
    use tsukuyomi_core::TurnState;

    /// A host under this one that also claims `read_context`: the wrapper's
    /// own must replace it, and everything else must reach it.
    struct Inner;

    #[async_trait]
    impl ToolHost for Inner {
        async fn definitions(&self) -> Result<Vec<ToolDef>> {
            Ok(vec![
                ToolDef::new("read_context", "the inner shadow", json!({})),
                ToolDef::new("other", "beside it", json!({})),
            ])
        }

        async fn execute(&self, name: &str, _arguments: &Value) -> Result<Value> {
            Ok(json!({ "inner": name }))
        }
    }

    fn user(text: &str) -> RigMessage {
        RigMessage::User {
            content: vec![UserContent::text(text)],
        }
    }

    fn assistant(text: &str) -> RigMessage {
        RigMessage::Assistant(rig_core::completion::AssistantMessage::new(vec![
            AssistantContent::text(text),
        ]))
    }

    async fn seeded() -> (tempfile::TempDir, Arc<tsukuyomi_core::FileRunStore>) {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let store = Arc::new(tsukuyomi_core::FileRunStore::new(
            scratch.path().join("store"),
        ));
        let conversation_b = vec![
            RigMessage::System {
                content: "the preamble nobody said".to_string(),
            },
            user("first in B"),
            assistant("the bot's reply in B"),
            user("latest in B"),
        ];
        store
            .save("discord:#999", TurnState::finished(&conversation_b))
            .await
            .expect("conversation B stored");
        let huge = vec![user(&"x".repeat(20_000)), user("after the huge one")];
        store
            .save("discord:#888", TurnState::finished(&huge))
            .await
            .expect("conversation with a huge message stored");
        let wordless = vec![RigMessage::System {
            content: "only a preamble".to_string(),
        }];
        store
            .save("discord:#777", TurnState::finished(&wordless))
            .await
            .expect("wordless conversation stored");
        (scratch, store)
    }

    fn text_of(value: &Value) -> &str {
        value.as_str().expect("a tool answer is text")
    }

    #[tokio::test]
    async fn a_seeded_conversation_reads_formatted_bounded_oldest_first() {
        let (_scratch, store) = seeded().await;
        let tools = ContextTools::new(store, Arc::new(Inner), "Kaguya");

        let definitions = tools.definitions().await.expect("definitions");
        let names: Vec<&str> = definitions.iter().map(|tool| tool.name.as_str()).collect();
        assert_eq!(
            names.iter().filter(|name| **name == "read_context").count(),
            1
        );
        assert!(names.contains(&"other"), "{names:?}");
        let delegated = tools.execute("other", &json!({})).await.expect("delegated");
        assert_eq!(delegated, json!({ "inner": "other" }));

        let read = tools
            .execute(
                "read_context",
                &json!({ "place": "discord:#999", "limit": 2 }),
            )
            .await
            .expect("conversation B reads");
        let read = text_of(&read);
        assert!(read.contains("Kaguya: the bot's reply in B"), "{read}");
        assert!(read.contains("person: latest in B"), "{read}");
        assert!(
            !read.contains("first in B"),
            "bounded to the last 2: {read}"
        );
        assert!(!read.contains("preamble nobody said"), "{read}");
        assert!(
            read.find("reply in B").unwrap() < read.find("latest in B").unwrap(),
            "oldest first: {read}"
        );

        let clamped = tools
            .execute(
                "read_context",
                &json!({ "place": "discord:#999", "limit": 500 }),
            )
            .await
            .expect("an over-large limit clamps, it does not refuse");
        let clamped = text_of(&clamped);
        assert!(clamped.contains("person: first in B"), "{clamped}");
        assert!(
            clamped.find("first in B").unwrap() < clamped.find("latest in B").unwrap(),
            "{clamped}"
        );

        let huge = tools
            .execute("read_context", &json!({ "place": "discord:#888" }))
            .await
            .expect("the huge conversation reads");
        let huge = text_of(&huge);
        assert!(huge.contains("person: after the huge one"), "{huge}");
        assert!(
            huge.chars().count() <= MAX_CHARS + 200,
            "{} chars: the bound held",
            huge.chars().count()
        );
        assert!(huge.contains("earlier message(s) not shown"), "{huge}");
    }

    #[tokio::test]
    async fn an_unknown_or_wordless_place_is_an_error_not_an_empty_success() {
        let (_scratch, store) = seeded().await;
        let tools = ContextTools::new(store, Arc::new(Inner), "Kaguya");
        for place in ["discord:#nope", "discord:#777"] {
            let error = tools
                .execute("read_context", &json!({ "place": place }))
                .await
                .expect_err("no readable conversation there");
            assert!(error.to_string().contains(place), "{error}");
        }
        let error = tools
            .execute("read_context", &json!({}))
            .await
            .expect_err("`place` is required");
        assert!(error.to_string().contains("place"), "{error}");
    }

    /// A child task at work: its turn is in flight, so its words live in the
    /// checkpoint and not in entries yet. The parent should still be able to
    /// read what it has done so far.
    #[tokio::test]
    async fn an_in_flight_turn_is_readable_before_it_is_saved() {
        let (_scratch, store) = seeded().await;
        let run = tsukuyomi_core::run::Run::start("the brief: look it up")
            .checkpoint();
        let context = "discord:#999/01M9T3DAZ8T5K6Z3E67D8V0H55";
        store
            .save(context, TurnState::in_flight(&run, &[]))
            .await
            .expect("the running turn stored");
        let tools = ContextTools::new(store, Arc::new(Inner), "Kaguya");
        let read = tools
            .execute("read_context", &json!({ "place": context }))
            .await
            .expect("a running task's context reads");
        assert!(
            text_of(&read).contains("the brief: look it up"),
            "{read}"
        );
    }
}
