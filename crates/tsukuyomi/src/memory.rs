//! The memory tools: `recall`, `remember`, `forget` and `memory_sql`, beside every other tool.
//!
//! Beside them, when the bot wires an artifact store in ([`MemoryTools::with_artifacts`]),
//! `artifact_put`, `artifact_get`, `artifact_list` and `artifact_delete`: a file kept past
//! the message it came in with, on the store's bucket (pots' shapes, over
//! `tsukuyomi_store::Artifacts`). Bytes enter inline — `text` for text, `base64` for
//! anything else — because this host has no file-reading seam of its own: the `read` tool
//! belongs to the tool server beside it and answers the model, not this host, so a
//! `path` argument here would read the bot process's filesystem, not the session's
//! workspace. A put may name its `place` (the conversation the model is in, as the
//! `task` tool's places are named): the file is then linked, by a `carried` edge, to
//! that conversation's latest stored entry — mid-turn, the last message the loop has
//! saved, since the in-progress answer has no row yet — so the conversation's returns
//! (an A2A task's artifacts) carry it.
//!
//! Memory, on the same database: facts kept on purpose in `memory`, and whatever tables
//! the bot makes for itself, searched together by `recall` and shaped with `memory_sql`. The
//! queries are `tsukuyomi_store::Memories`'; this is how the model sees them. A database that
//! does not answer says so, because "no answer" and "nothing there" are different things and
//! the model must not take one for the other.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;
use surrealdb::types::{RecordId, RecordIdKey};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::artifacts::MAX_ARTIFACT_BYTES;
use tsukuyomi_store::{Artifacts, Memories, Put, StatementResult};

use crate::embed::Embed;
use crate::text::cut;

/// The most characters of a `memory_sql` answer the model is handed.
const SQL_CHARS: usize = 8_000;
/// A text artifact up to this many characters comes back from `artifact_get`
/// in the answer; anything else is described, not shown (pots' bound).
const INLINE_CHARS: usize = 8_000;
/// How many artifacts `artifact_list` gives unless asked, and at most.
const ARTIFACTS: usize = 20;
const MAX_ARTIFACTS: usize = 100;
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
    /// Keeps a file past its message, when the bot wires the bucket store in.
    /// Absent, the artifact tools are not advertised — as recall is words-only
    /// without an embedder, but degraded rather than absent there because the
    /// memory itself always exists; no bucket, no artifact tools.
    artifacts: Option<Artifacts>,
    /// The published-URL template from `[web].url_template`, when set: the
    /// artifact tools' answers then carry each artifact's `url`. Absent, no
    /// URLs are published — the bot serves no artifact HTTP itself, and the
    /// separate `tsukuyomi-web` binary is what a rendered URL lands on.
    artifact_url_template: Option<String>,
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
            artifacts: None,
            artifact_url_template: None,
            written: Arc::new(Notify::new()),
        }
    }

    /// Recall by meaning too, with `embedder`, and tell `written` when a tool wrote.
    pub fn with_embedder(mut self, embedder: Arc<dyn Embed>, written: Arc<Notify>) -> Self {
        self.embedder = Some(embedder);
        self.written = written;
        self
    }

    /// Keep files on the bucket store `artifacts`: the `artifact_*` tools join
    /// the catalogue, and a put's text reaches the embedding sweep like a
    /// written fact does.
    pub fn with_artifacts(mut self, artifacts: Artifacts) -> Self {
        self.artifacts = Some(artifacts);
        self
    }

    /// Publish artifact URLs by rendering `template` (already validated to
    /// contain `{id}` where it resolved) with each artifact's bare id:
    /// `artifact_put`/`get`/`list` answers then carry a `url` field beside
    /// the ones they carry today. `None` (the default) publishes nothing.
    pub fn with_artifact_url_template(mut self, template: Option<String>) -> Self {
        self.artifact_url_template = template;
        self
    }

    /// One artifact's published URL, when a template is configured and the
    /// artifact has the string id every kept artifact has.
    fn artifact_url(&self, artifact: &tsukuyomi_store::model::Artifact) -> Option<String> {
        let template = self.artifact_url_template.as_deref()?;
        let id = artifact.id.as_ref().and_then(bare_key)?;
        Some(render_url(template, &id))
    }

    /// The store, when wired: a tool called without one refuses by name rather
    /// than being advertised and failing mysteriously.
    fn artifacts(&self) -> Result<&Artifacts> {
        self.artifacts.as_ref().ok_or_else(|| {
            Error::Tool("no artifact store is wired in, so there are no artifacts".into())
        })
    }

    const NAMES: [&'static str; 8] = [
        "recall",
        "remember",
        "forget",
        "memory_sql",
        "artifact_put",
        "artifact_get",
        "artifact_list",
        "artifact_delete",
    ];

    fn definitions() -> Vec<ToolDef> {
        let object = |properties: Value, required: &[&str]| json!({ "type": "object", "properties": properties, "required": required });
        let tools = vec![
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
        ];
        tools
    }

    /// The `artifact_*` tools, as the model sees them: advertised only when a
    /// store is wired in (see [`MemoryTools::with_artifacts`]).
    fn artifact_definitions(&self) -> Vec<ToolDef> {
        let object = |properties: Value, required: &[&str]| json!({ "type": "object", "properties": properties, "required": required });
        let mut tools = vec![
            ToolDef::new(
                "artifact_put",
                format!(
                    "Keep a file past the message it came in with: it stays until artifact_delete, and its id is something a memory can hold. \
                     text: the text to keep, or base64: the bytes to keep, base64-encoded. One of them — put takes no path; read a file yourself first when a file's text is what belongs in the artifact. \
                     At most {} bytes. name: what to call it. about: what it is, in your words, so a later artifact_list can find it. \
                     source: where it came from, such as a message address, a task or a URL (by default, the place). by: who put it (by default, the bot). \
                     content_type: when the name does not say. visibility: listed also publishes it into the web viewer's list; unlisted (the default) is reachable by the link and id a put returns but absent from the viewer list (artifact_list here still sees it); private is reserved for owner-only access and behaves as unlisted for now. place: the conversation you are in — the address this conversation is at — so the file is linked to its latest message and rides with that conversation's returns; omit it for a file that belongs to no message here. \
                     The same bytes put twice are one artifact: the second put returns the first, with its name and source. Keeping a file shows it to no one by itself: sharing it is either the published url its answer carries when one is configured — pass that link to the person — or attach, which posts the file itself into a chat message as a file part at a place you copy.",
                    size_of(MAX_ARTIFACT_BYTES)
                ),
                object(
                    json!({
                        "text": { "type": "string" },
                        "base64": { "type": "string" },
                        "name": { "type": "string" },
                        "about": { "type": "string" },
                        "source": { "type": "string" },
                        "by": { "type": "string" },
                        "content_type": { "type": "string" },
                        "visibility": { "type": "string", "enum": ["listed", "unlisted", "private"] },
                        "place": { "type": "string" }
                    }),
                    &[],
                ),
            ),
            ToolDef::new(
                "artifact_get",
                format!(
                    "Fetch an artifact by its id, as artifact_put and artifact_list give. A text artifact up to {INLINE_CHARS} characters comes back in the answer; anything else is answered with its size and type, not its bytes."
                ),
                object(json!({ "id": { "type": "string" } }), &["id"]),
            ),
            ToolDef::new(
                "artifact_list",
                "What artifacts exist, newest first, without fetching any of them: id, size, type, name, what each is about and where it came from. \
                 about: only those whose name or description contains this text. since: only those kept on or after a date, ISO 8601. limit: 20 by default, at most 100.",
                object(
                    json!({
                        "about": { "type": "string" },
                        "since": { "type": "string" },
                        "limit": { "type": "integer" }
                    }),
                    &[],
                ),
            ),
            ToolDef::new(
                "artifact_delete",
                "Remove an artifact by its id: its record and its bytes. This cannot be undone, and a memory that holds the id then points at nothing. \
                 Use it for a file that should not be kept or that someone asked you to drop, not to tidy.",
                object(json!({ "id": { "type": "string" } }), &["id"]),
            ),
        ];
        // With a template configured the model should know the answers carry
        // a URL a person can open — put/get/list, never delete, whose artifact
        // is gone by the time it answers.
        if self.artifact_url_template.is_some() {
            for tool in &mut tools[..3] {
                tool.description.push_str(
                    " Its answer also carries the artifact's published `url`, rendered from the configured template: pass that link straight back to the person you are answering, in place of the id, which they cannot open.",
                );
            }
        }
        tools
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
                // one returned it — the "(4×)" mark, said only when there are some, so a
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

    #[tracing::instrument(name = "tool.artifact_put", level = "debug", skip_all)]
    async fn artifact_put(&self, arguments: &Value) -> Result<Value> {
        let artifacts = self.artifacts()?;
        let inline = optional(arguments, "text");
        let encoded = optional(arguments, "base64");
        let bytes: Vec<u8> = match (inline, encoded) {
            (Some(text), None) => text.as_bytes().to_vec(),
            (None, Some(encoded)) => decode_base64(encoded).ok_or_else(|| {
                Error::Tool("`base64` is not base64: the bytes, encoded".into())
            })?,
            _ => {
                return Err(Error::Tool(
                    "artifact_put takes one of text or base64: the text to keep, or the bytes, base64-encoded"
                        .into(),
                ))
            }
        };
        let name = optional(arguments, "name");
        // Inline text with no name is text/plain unless the put says otherwise;
        // a name still types it (a `.md` name is markdown), as the store infers.
        let content_type = optional(arguments, "content_type")
            .or_else(|| (inline.is_some() && name.is_none()).then_some("text/plain"));
        let place = optional(arguments, "place");
        let visibility = match optional(arguments, "visibility") {
            None | Some("unlisted") => tsukuyomi_store::model::ArtifactVisibility::Unlisted,
            Some("listed") => tsukuyomi_store::model::ArtifactVisibility::Listed,
            Some("private") => tsukuyomi_store::model::ArtifactVisibility::Private,
            Some(other) => {
                return Err(Error::Tool(format!(
                    "`visibility` is {other:?}: listed, unlisted or private"
                )))
            }
        };
        let kept = artifacts
            .put(Put {
                bytes: &bytes,
                name,
                content_type,
                about: optional(arguments, "about"),
                source: optional(arguments, "source").or(place),
                by: Some(optional(arguments, "by").unwrap_or("bot")),
                visibility,
            })
            .await
            .map_err(unanswered)?;
        self.written.notify_one();
        // Linkage: the put joins the conversation it was put in, through that
        // conversation's latest stored entry — the message the turn is writing
        // under, as far as the store knows it mid-turn (the in-progress answer
        // has no entry row yet). A put with no place, or in a conversation with
        // no entries yet, is kept unlinked and says so.
        let link_note = match place {
            Some(place) => match artifacts.latest_entry(place).await {
                Ok(Some(entry)) => {
                    let artifact = kept.artifact.id.clone().expect("a kept artifact has an id");
                    match artifacts.link(entry, artifact).await {
                        Ok(()) => format!(" Linked to {place}'s latest message."),
                        Err(error) => {
                            format!(" Kept, but not linked to {place}'s latest message ({error}).")
                        }
                    }
                }
                Ok(None) => format!(" Kept, but there is no message in {place} yet to link it to."),
                Err(error) => {
                    format!(" Kept, but {place}'s latest message could not be read ({error}).")
                }
            },
            None => String::new(),
        };
        let artifact = &kept.artifact;
        let url = self.artifact_url(artifact);
        Ok(Value::String(format!(
            "{} as {}.\n{}\nsha256 {}{link_note}",
            if kept.created { "Kept" } else { "Already kept" },
            record_id(artifact.id.as_ref().expect("a kept artifact has an id")),
            artifact_line(artifact, url.as_deref()),
            artifact.sha256,
        )))
    }

    #[tracing::instrument(name = "tool.artifact_get", level = "debug", skip_all)]
    async fn artifact_get(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "id")?;
        let got = self.artifacts()?.get(id).await.map_err(unanswered)?;
        let Some(got) = got else {
            return Ok(Value::String(format!(
                "There is no artifact {id}; nothing was fetched."
            )));
        };
        let url = self.artifact_url(&got.artifact);
        let line = artifact_line(&got.artifact, url.as_deref());
        match &got.artifact.text {
            Some(body) => {
                let more = body.chars().count().saturating_sub(INLINE_CHARS);
                Ok(Value::String(format!(
                    "{line}\n\n{}{}",
                    cut(body, INLINE_CHARS),
                    if more > 0 {
                        format!(
                            "\n({more} more characters; this answer shows the first {INLINE_CHARS})"
                        )
                    } else {
                        String::new()
                    }
                )))
            }
            None => Ok(Value::String(format!(
                "{line}\nThis is {} of {}; its bytes are not shown here.",
                size_of(got.bytes.len()),
                got.artifact
                    .content_type
                    .as_deref()
                    .unwrap_or("application/octet-stream"),
            ))),
        }
    }

    #[tracing::instrument(name = "tool.artifact_list", level = "debug", skip_all)]
    async fn artifact_list(&self, arguments: &Value) -> Result<Value> {
        let about = optional(arguments, "about");
        let since = match optional(arguments, "since") {
            Some(raw) => Some(parse_since(raw)?),
            None => None,
        };
        let limit = arguments
            .get("limit")
            .and_then(Value::as_u64)
            .map_or(ARTIFACTS, |limit| (limit as usize).clamp(1, MAX_ARTIFACTS));
        let listed = self
            .artifacts()?
            .list(about, since, limit)
            .await
            .map_err(unanswered)?;
        if listed.is_empty() {
            return Ok(Value::String("No artifacts match.".to_string()));
        }
        let lines: Vec<String> = listed
            .iter()
            .map(|artifact| {
                let url = self.artifact_url(artifact);
                artifact_line(artifact, url.as_deref())
            })
            .collect();
        Ok(Value::String(format!(
            "Artifacts (id, size, type, name):\n{}",
            lines.join("\n")
        )))
    }

    #[tracing::instrument(name = "tool.artifact_delete", level = "debug", skip_all)]
    async fn artifact_delete(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "id")?;
        let removed = self.artifacts()?.delete(id).await.map_err(unanswered)?;
        self.written.notify_one();
        Ok(Value::String(match removed {
            // No url: the artifact is gone, so its published URL would be dead.
            Some(artifact) => format!(
                "Removed {}.\n{}",
                record_id(artifact.id.as_ref().expect("a removed artifact had an id")),
                artifact_line(&artifact, None)
            ),
            None => format!("There is no {id}; nothing was removed."),
        }))
    }
}

#[async_trait]
impl ToolHost for MemoryTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut tools = self.tools.definitions().await?;
        tools.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        tools.extend(Self::definitions());
        if self.artifacts.is_some() {
            tools.extend(self.artifact_definitions());
        }
        Ok(tools)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        let answer = match name {
            "recall" => self.recall(arguments).await,
            "remember" => self.remember(arguments).await,
            "forget" => self.forget(arguments).await,
            "memory_sql" => self.sql(arguments).await,
            "artifact_put" => self.artifact_put(arguments).await,
            "artifact_get" => self.artifact_get(arguments).await,
            "artifact_list" => self.artifact_list(arguments).await,
            "artifact_delete" => self.artifact_delete(arguments).await,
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

/// A record id's bare key, when it is the string key every artifact id is.
fn bare_key(id: &RecordId) -> Option<String> {
    match &id.key {
        RecordIdKey::String(key) => Some(key.clone()),
        _ => None,
    }
}

/// A published URL: the validated template with the artifact's bare id in
/// every `{id}` it carries. Validation lives at config resolution; this is
/// the render, and it cannot fail.
fn render_url(template: &str, id: &str) -> String {
    template.replace("{id}", id)
}

/// One artifact as a line the agent can read and cite: id, size, type, name, then
/// what it is about and where it came from (pots' line) — and, when one is
/// published, its `url`, so a person reading over the agent's shoulder can
/// open the file the citation names.
fn artifact_line(artifact: &tsukuyomi_store::model::Artifact, url: Option<&str>) -> String {
    let id = artifact
        .id
        .as_ref()
        .map(record_id)
        .unwrap_or_else(|| "artifact:?".to_string());
    let parts = [
        id,
        size_of(usize::try_from(artifact.size).unwrap_or(0)),
        artifact
            .content_type
            .clone()
            .unwrap_or_else(|| "application/octet-stream".to_string()),
        artifact
            .name
            .clone()
            .unwrap_or_else(|| "(no name)".to_string()),
    ];
    let mut tail: Vec<String> = Vec::new();
    if let Some(about) = &artifact.about {
        tail.push(format!("about: {}", cut(about, 160)));
    }
    if let Some(source) = &artifact.source {
        tail.push(format!("from {source}"));
    }
    if let Some(by) = &artifact.by {
        tail.push(format!("by {by}"));
    }
    if let Some(url) = url {
        tail.push(format!("url {url}"));
    }
    let head = format!("- {}", parts.join("  "));
    if tail.is_empty() {
        head
    } else {
        format!("{head} — {}", tail.join("; "))
    }
}

/// A record id as the string ids spell it (`artifact:<key>`): the typed
/// `RecordId` has no `Display`, and every id this host renders has a string key.
fn record_id(id: &RecordId) -> String {
    match &id.key {
        RecordIdKey::String(key) => format!("{}:{key}", id.table),
        other => format!("{}:{other:?}", id.table),
    }
}

/// A byte count as the model reads it.
fn size_of(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

/// A `since` argument: an ISO 8601 date-time, or a bare date at midnight UTC.
fn parse_since(raw: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(parsed.with_timezone(&chrono::Utc));
    }
    if let Ok(day) = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && let Some(midnight) = day.and_hms_opt(0, 0, 0)
    {
        return Ok(midnight.and_utc());
    }
    Err(Error::Tool(format!(
        "`{raw}` is not a date: since takes an ISO 8601 date, such as 2026-01-01"
    )))
}

/// Base64 to bytes, whitespace ignored, padding required to be well-formed;
/// `None` when the input is not base64. Written out — eight lines, as the
/// store's credential decoder is — rather than a dependency for one call.
fn decode_base64(text: &str) -> Option<Vec<u8>> {
    let alphabet = |byte: u8| -> Option<u32> {
        Some(match byte {
            b'A'..=b'Z' => u32::from(byte - b'A'),
            b'a'..=b'z' => u32::from(byte - b'a') + 26,
            b'0'..=b'9' => u32::from(byte - b'0') + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        })
    };
    let compact: Vec<u8> = text
        .bytes()
        .filter(|byte| !byte.is_ascii_whitespace())
        .collect();
    if compact.is_empty() || compact.len() % 4 != 0 {
        return None;
    }
    let chunks = compact.len() / 4;
    let mut out = Vec::with_capacity(chunks * 3);
    for (index, chunk) in compact.chunks(4).enumerate() {
        // Padding closes the encoding: at most two, only at the end of the
        // final chunk, and never in its first two positions.
        let padding = chunk.iter().filter(|byte| **byte == b'=').count();
        if padding > 2 || (padding > 0 && index + 1 != chunks) {
            return None;
        }
        let mut accumulator = 0u32;
        for (position, byte) in chunk.iter().enumerate() {
            if *byte == b'=' && position < 2 {
                return None;
            }
            let value = if *byte == b'=' { 0 } else { alphabet(*byte)? };
            accumulator = (accumulator << 6) | value;
        }
        out.push((accumulator >> 16) as u8);
        if padding < 2 {
            out.push((accumulator >> 8) as u8);
        }
        if padding < 1 {
            out.push(accumulator as u8);
        }
    }
    Some(out)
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
    fn a_published_url_renders_the_bare_id_and_rides_the_line() {
        // Every {id} renders, with the bare 16-hex key — never artifact:<key>.
        assert_eq!(
            render_url("https://kaguya.example/{id}", "0123456789abcdef"),
            "https://kaguya.example/0123456789abcdef"
        );
        assert_eq!(render_url("{id}/{id}", "ab"), "ab/ab");
        let id = RecordId::new("artifact", "0123456789abcdef");
        assert_eq!(bare_key(&id).as_deref(), Some("0123456789abcdef"));

        let artifact = tsukuyomi_store::model::Artifact {
            id: Some(id),
            name: Some("notes.md".to_string()),
            content_type: Some("text/markdown".to_string()),
            size: 5,
            sha256: "0".repeat(64),
            about: None,
            source: None,
            by: None,
            visibility: tsukuyomi_store::model::ArtifactVisibility::Unlisted,
            text: None,
            at: surrealdb::types::Datetime::default(),
        };
        let with_url = artifact_line(&artifact, Some("https://kaguya.example/0123456789abcdef"));
        assert!(
            with_url.contains("url https://kaguya.example/0123456789abcdef"),
            "{with_url}"
        );
        let without = artifact_line(&artifact, None);
        assert!(!without.contains("url https://"), "{without}");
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
