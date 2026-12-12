//! The memory tools: `recall`, `remember`, `forget` and `memory_sql`, beside every other tool.
//!
//! pots' memory, on the same database: facts kept on purpose in `memory`, and whatever tables
//! the bot makes for itself, searched together by `recall` and shaped with `memory_sql`. The
//! queries are `tsukuyomi_store::Memories`'; this is how the model sees them. A database that
//! does not answer says so, because "no answer" and "nothing there" are different things and
//! the model must not take one for the other.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::{Memories, StatementResult};

use crate::embed::Embed;
use crate::text::cut;

/// The most characters of a `memory_sql` answer the model is handed.
const SQL_CHARS: usize = 8_000;
/// The longest a fact `remember` keeps.
pub const FACT_CHARS: usize = 1_000;
/// How many hits `recall` gives unless asked, and at most.
const HITS: usize = 8;
const MAX_HITS: usize = 25;
/// How much of each hit's text `recall` shows.
const HIT_CHARS: usize = 400;
/// How long a question's embedding may take before recall goes on with words alone.
const EMBED_WAIT: Duration = Duration::from_secs(10);
/// What `remember`'s `kind` may be: the `memory.kind` the schema allows.
pub const KINDS: &[&str] = &[
    "identity",
    "preference",
    "goal",
    "project",
    "decision",
    "technical",
    "relationship",
    "routine",
    "lesson",
    "work",
    "fact",
];

/// Every tool `tools` has, and the memory's.
pub struct MemoryTools {
    memories: Memories,
    tools: Arc<dyn ToolHost>,
    /// What turns a question into a vector, when `[embedding]` names one.
    embedder: Option<Arc<dyn Embed>>,
    /// Tells the embedding sweep something was written.
    written: Arc<Notify>,
}

impl MemoryTools {
    /// The memory tools over `memories`, beside `tools`.
    pub fn new(memories: Memories, tools: Arc<dyn ToolHost>) -> Self {
        Self {
            memories,
            tools,
            embedder: None,
            written: Arc::new(Notify::new()),
        }
    }

    /// Recall by meaning too, with `embedder`, and tell `written` when a tool wrote.
    pub fn with_embedder(mut self, embedder: Arc<dyn Embed>, written: Arc<Notify>) -> Self {
        self.embedder = Some(embedder);
        self.written = written;
        self
    }

    const NAMES: [&'static str; 4] = ["recall", "remember", "forget", "memory_sql"];

    fn definitions() -> Vec<ToolDef> {
        let object = |properties: Value, required: &[&str]| json!({ "type": "object", "properties": properties, "required": required });
        vec![
            ToolDef::new(
                "recall",
                format!(
                    "Ask your memory what it knows that bears on a question, best first: your kept \
                     facts, every table of yours with a FULLTEXT index, and, by meaning, what \
                     was said in your conversations, each hit with its table:id. Use it freely and before guessing, on anything that could touch a \
                     person, a preference, a past decision, an id or an earlier conversation; \
                     several in one turn is fine. query: what you want to know, in your own words. \
                     about: a person's address, to ask only about them. limit: at most {MAX_HITS}, \
                     {HITS} by default."
                ),
                object(
                    json!({
                        "query": { "type": "string" },
                        "about": { "type": "string" },
                        "limit": { "type": "integer" }
                    }),
                    &["query"],
                ),
            ),
            ToolDef::new(
                "remember",
                format!(
                    "Keep one fact on purpose, in your own words: what should still be true next \
                     week, such as a decision and why, an id, how something is set up, a \
                     preference someone stated. text: one or two self-contained sentences, at \
                     most {FACT_CHARS} characters. kind: one of {}; fact when none fits. about: \
                     the address of the person it is about. quoted: true when it is someone's \
                     own words. The same text twice is one memory. For things with fields, make \
                     a table with memory_sql instead.",
                    KINDS.join(", ")
                ),
                object(
                    json!({
                        "text": { "type": "string" },
                        "kind": { "type": "string" },
                        "about": { "type": "string" },
                        "quoted": { "type": "boolean" }
                    }),
                    &["text"],
                ),
            ),
            ToolDef::new(
                "forget",
                "Delete a kept fact that is wrong, stale or that someone asked you to drop. id: \
                 the memory:… id recall gave. This cannot be undone. Rows of your own tables are \
                 deleted with memory_sql.",
                object(json!({ "id": { "type": "string" } }), &["id"]),
            ),
            ToolDef::new(
                "memory_sql",
                format!(
                    "Run SurrealQL against your own database: SELECT, CREATE, UPDATE, UPSERT, \
                     RELATE, DEFINE, INFO FOR DB. Make tables as the data needs them, \
                     schemaless or schemafull. query: one or more statements. params: values for \
                     the $variables in it, as JSON, so a string stays a string. Each statement \
                     answers with its result or its error. A DELETE or REMOVE is permanent. It \
                     waits a few seconds, and an answer over {SQL_CHARS} characters is cut, so \
                     ask for the fields you need."
                ),
                object(
                    json!({ "query": { "type": "string" }, "params": { "type": "object" } }),
                    &["query"],
                ),
            ),
        ]
    }

    #[tracing::instrument(
        name = "tool.recall",
        level = "debug",
        skip_all,
        fields(query, about, words_only)
    )]
    async fn recall(&self, arguments: &Value) -> Result<Value> {
        let query = text(arguments, "query")?;
        let about = optional(arguments, "about");
        let limit = arguments
            .get("limit")
            .and_then(Value::as_u64)
            .map_or(HITS, |limit| (limit as usize).clamp(1, MAX_HITS));
        let (vector, words_only) = match &self.embedder {
            None => (None, None),
            Some(embedder) => match tokio::time::timeout(EMBED_WAIT, embedder.query(query)).await {
                Ok(Ok(vector)) => (Some(vector), None),
                Ok(Err(error)) => (None, Some(error.to_string())),
                Err(_) => (
                    None,
                    Some(format!("no answer in {}s", EMBED_WAIT.as_secs())),
                ),
            },
        };
        let span = tracing::Span::current();
        span.record("query", query);
        if let Some(about) = about {
            span.record("about", about);
        }
        span.record("words_only", words_only.is_some());
        if let Some(why) = &words_only {
            tracing::warn!(why, "recall by words alone");
        }
        let note = words_only
            .map(|why| format!("\n(Matched by words only: meaning search is down, {why}.)"))
            .unwrap_or_default();
        let hits = self
            .memories
            .recall(query, about, limit, vector.as_deref())
            .await
            .map_err(unanswered)?;
        if hits.is_empty() {
            return Ok(Value::String(format!(
                "Your memory has nothing for \"{query}\"{}.{note}",
                about
                    .map(|about| format!(" about {about}"))
                    .unwrap_or_default()
            )));
        }
        let lines: Vec<String> = hits
            .iter()
            .map(|hit| {
                let column = if hit.column == "text" {
                    String::new()
                } else {
                    format!(" ({})", hit.column)
                };
                // The score the store ranked it by, and how many recalls before this
                // one returned it — pots' "(4×)", said only when there are some, so a
                // first answer reads as it always did.
                let times = if hit.hits > 0 {
                    format!(" ({}×)", hit.hits)
                } else {
                    String::new()
                };
                format!(
                    "- {:.2}{times} · {}{column}: {}",
                    hit.score,
                    hit.id,
                    cut(&hit.text, HIT_CHARS)
                )
            })
            .collect();
        Ok(Value::String(format!("{}{note}", lines.join("\n"))))
    }

    #[tracing::instrument(name = "tool.remember", level = "debug", skip_all)]
    async fn remember(&self, arguments: &Value) -> Result<Value> {
        let said = text(arguments, "text")?;
        let length = said.chars().count();
        if length > FACT_CHARS {
            return Err(Error::Tool(format!(
                "remember keeps one fact, at most {FACT_CHARS} characters, and this is {length}: \
                 keep the long version in a table of yours with memory_sql"
            )));
        }
        let kind = optional(arguments, "kind").unwrap_or("fact");
        if !KINDS.contains(&kind) {
            return Err(Error::Tool(format!(
                "kind is one of {}; `{kind}` is not",
                KINDS.join(", ")
            )));
        }
        let quoted = arguments.get("quoted").and_then(Value::as_bool) == Some(true);
        let about = optional(arguments, "about");
        let kept = self
            .memories
            .remember(said, kind, quoted, about)
            .await
            .map_err(unanswered)?;
        self.written.notify_one();
        Ok(Value::String(if kept.created {
            format!("Kept as {}.", kept.id)
        } else {
            format!("Already kept as {}; nothing was kept twice.", kept.id)
        }))
    }

    #[tracing::instrument(name = "tool.forget", level = "debug", skip_all)]
    async fn forget(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "id")?;
        let was = self.memories.forget(id).await.map_err(unanswered)?;
        Ok(Value::String(if was {
            format!("Forgot {id}.")
        } else {
            format!("There is no {id}; nothing was removed.")
        }))
    }

    #[tracing::instrument(name = "tool.memory_sql", level = "debug", skip_all)]
    async fn sql(&self, arguments: &Value) -> Result<Value> {
        let query = text(arguments, "query")?;
        let mut vars = Vec::new();
        match arguments.get("params") {
            None | Some(Value::Null) => {}
            Some(Value::Object(params)) => {
                for (name, value) in params {
                    if !variable(name) {
                        return Err(Error::Tool(format!(
                            "`{name}` is not a variable name: letters, digits and underscores, as in $name"
                        )));
                    }
                    vars.push((name.clone(), value.clone()));
                }
            }
            Some(_) => {
                return Err(Error::Tool(
                    "params is an object of names and values".into(),
                ));
            }
        }
        let answers = self.memories.sql(query, &vars).await.map_err(unanswered)?;
        let failed = answers.iter().filter(|answer| !answer.ok()).count();
        tracing::info!(query = %cut(query, 400), statements = answers.len(), failed, "memory_sql");
        self.written.notify_one();
        Ok(Value::String(render(&answers)))
    }
}

#[async_trait]
impl ToolHost for MemoryTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut tools = self.tools.definitions().await?;
        tools.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        tools.extend(Self::definitions());
        Ok(tools)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        let answer = match name {
            "recall" => self.recall(arguments).await,
            "remember" => self.remember(arguments).await,
            "forget" => self.forget(arguments).await,
            "memory_sql" => self.sql(arguments).await,
            _ => return self.tools.execute(name, arguments).await,
        };
        if let Err(error) = &answer {
            tracing::debug!(tool = name, %error, "a memory tool refused or failed");
        }
        answer
    }
}

/// The statements' answers as the model reads them: one statement is its JSON, several are
/// numbered, and a failure is `ERR:` and the reason.
fn render(answers: &[StatementResult]) -> String {
    let body = |answer: &StatementResult| match (&answer.result, answer.ok()) {
        (result, true) => result.to_string(),
        (Value::String(why), false) => format!("ERR: {why}"),
        (other, false) => format!("ERR: {other}"),
    };
    let whole = match answers {
        [] => "The database ran the query and answered no statements.".to_string(),
        [one] => body(one),
        many => many
            .iter()
            .enumerate()
            .map(|(index, answer)| format!("[{}] {}", index + 1, body(answer)))
            .collect::<Vec<_>>()
            .join("\n"),
    };
    let length = whole.chars().count();
    if length <= SQL_CHARS {
        return whole;
    }
    let first: String = whole.chars().take(SQL_CHARS).collect();
    format!("{first}\n… cut at {SQL_CHARS} of {length} characters; ask for fewer rows or fields.")
}

/// A store error as the model should read it: the database did not answer, which says
/// nothing about what it holds. A tool's own refusal passes through as it is.
fn unanswered(error: Error) -> Error {
    match error {
        Error::Tool(why) => Error::Tool(why),
        other => Error::Tool(format!(
            "the database did not answer ({other}); this says nothing about what it holds"
        )),
    }
}

/// The string argument `key`, which must be there and not blank.
fn text<'a>(arguments: &'a Value, key: &str) -> Result<&'a str> {
    optional(arguments, key)
        .ok_or_else(|| Error::Tool(format!("this tool needs `{key}`, a string")))
}

/// The string argument `key`, when it is there and not blank.
fn optional<'a>(arguments: &'a Value, key: &str) -> Option<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Whether `name` can follow a `$`.
fn variable(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(status: &str, result: Value) -> StatementResult {
        serde_json::from_value(json!({ "status": status, "result": result })).unwrap()
    }

    #[test]
    fn one_statement_is_its_json_and_several_are_numbered() {
        assert_eq!(render(&[answer("OK", json!([{ "a": 1 }]))]), r#"[{"a":1}]"#);
        let several = render(&[
            answer("OK", json!(null)),
            answer("ERR", json!("no such table")),
        ]);
        assert_eq!(several, "[1] null\n[2] ERR: no such table");
        assert!(render(&[]).contains("no statements"));
    }

    #[test]
    fn a_long_answer_is_cut_and_says_so() {
        let long = render(&[answer("OK", json!("x".repeat(SQL_CHARS + 50)))]);
        assert!(
            long.contains(&format!("cut at {SQL_CHARS} of")),
            "{}",
            &long[long.len() - 80..]
        );
    }

    #[test]
    fn a_variable_is_a_name_a_dollar_can_take() {
        assert!(variable("name"));
        assert!(variable("_x1"));
        assert!(!variable("1x"));
        assert!(!variable("a-b"));
        assert!(!variable(""));
    }

    #[test]
    fn a_database_that_did_not_answer_says_so_and_a_refusal_stays_one() {
        let down = unanswered(Error::Store("connection refused".into()));
        assert!(
            down.to_string()
                .contains("says nothing about what it holds"),
            "{down}"
        );
        let refused = unanswered(Error::Tool("kind is one of …".into()));
        assert_eq!(
            refused.to_string(),
            Error::Tool("kind is one of …".into()).to_string()
        );
    }
}
