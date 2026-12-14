//! The `attach` tool: a kept artifact, posted in chat as a file.
//!
//! A `DecisionTools`-shaped wrapper: its own `attach` name is intercepted and every
//! other tool delegates to the host under it. Tools are context-free, so the model
//! copies the `place` it works for, exactly as `send` and `task` start do — and a
//! task's `<parent>/<ulid>` context strips to the root place it forked from
//! ([`crate::tasks::parent_place`]), like progress: a person only ever sees that
//! place, and no platform owns the task-shaped address.
//!
//! Posting goes through the seam a wake's answer already uses:
//! [`crate::clock::Poster`]'s `post_parts` — record-before-send in the outbox,
//! then the owning platform's `Platform::send_parts`, which is what uploads
//! inline file parts as Discord attachments. Bytes over a surface's limit, and
//! every file on a text-only surface, are named in the text instead of being
//! attached; that rendering is the platform's, not this tool's, so what this
//! tool reports is a handoff (the parts were posted at the place), never a
//! promise that every surface uploaded the bytes. The message is posted
//! immediately as its own, ahead of the turn's answer, so the file lands even
//! when the turn goes on or fails — the shape the old pots Discord `call`
//! tool's `file` parameter had.
//!
//! The two things this host needs are held as traits ([`ArtifactSource`],
//! [`PartsPoster`]) so it can be tested against recorded fakes with no
//! database and no platform, the way `DecisionTools` holds its `Decider`.
//! Production wires the store's `Artifacts` and the clock's `Poster` (see
//! `bot.rs`); absent either, the tool is not advertised, exactly as the
//! artifact tools are absent without a bucket store (`memory.rs`).

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};

use crate::channels::Part;
use crate::tasks::parent_place;

/// How many files one `attach` posts in its one message. A message carries a
/// handful of attachments before a surface names the rest in text anyway,
/// and every fetched artifact's bytes are held in memory at once (the store
/// keeps one file's bytes in memory to hash and send it), so the batch is
/// bounded here and the rest is a second call.
const MAX_FILES: usize = 10;

/// One kept artifact as `attach` needs it: the name and content type from its
/// row, and its bytes from the bucket.
#[derive(Debug, Clone, PartialEq)]
pub struct Fetched {
    /// What to call it, as the put named it; `None` when it was kept unnamed.
    pub name: Option<String>,
    /// The media type the row carries, when it carries one.
    pub content_type: Option<String>,
    /// The file's bytes, hash-checked by the store on the way out.
    pub bytes: Vec<u8>,
}

/// Where a kept artifact's bytes are got: the store's `Artifacts`, or a fake
/// with a map of them. `None` is "no artifact has this id"; a malformed id is
/// the store's own refusal, which says what an id is.
#[async_trait]
pub trait ArtifactSource: Send + Sync + 'static {
    /// The artifact `id`'s name, type and bytes, or `None` when there is none.
    async fn artifact(&self, id: &str) -> Result<Option<Fetched>>;
}

#[async_trait]
impl ArtifactSource for tsukuyomi_store::Artifacts {
    async fn artifact(&self, id: &str) -> Result<Option<Fetched>> {
        Ok(self.get(id).await?.map(|got| Fetched {
            name: got.artifact.name,
            content_type: got.artifact.content_type,
            bytes: got.bytes,
        }))
    }
}

/// Where a parts-carrying message is said at a place: the clock's `Poster`
/// in production (record-before-send, then the owning platform's
/// `send_parts`), or a fake recording what it was handed in tests. Answers
/// with the new message's address, as the platform spells it.
#[async_trait]
pub trait PartsPoster: Send + Sync + 'static {
    async fn post_parts(&self, place: &str, parts: &[Part]) -> Result<String, String>;
}

#[async_trait]
impl PartsPoster for crate::clock::Poster {
    async fn post_parts(&self, place: &str, parts: &[Part]) -> Result<String, String> {
        crate::clock::Poster::post_parts(self, place, parts).await
    }
}

/// The `attach` tool, beside every tool `tools` serves.
pub struct AttachTools {
    /// Keeps a file past its message, when wired; see [`AttachTools::with_artifacts`].
    artifacts: Option<Arc<dyn ArtifactSource>>,
    /// Says parts at a place, when wired; see [`AttachTools::with_poster`].
    poster: Option<Arc<dyn PartsPoster>>,
    tools: Arc<dyn ToolHost>,
}

impl AttachTools {
    /// The attach tool beside `tools`, with nothing to attach through yet:
    /// not advertised until both seams are wired (see [`Self::with_artifacts`]
    /// and [`Self::with_poster`]), so a caller wired by halves is refused by
    /// name instead of advertised and failing mysteriously.
    pub fn new(tools: Arc<dyn ToolHost>) -> Self {
        Self {
            artifacts: None,
            poster: None,
            tools,
        }
    }

    /// Fetch kept artifacts through `artifacts`.
    pub fn with_artifacts(mut self, artifacts: Arc<dyn ArtifactSource>) -> Self {
        self.artifacts = Some(artifacts);
        self
    }

    /// Post the file parts through `poster`.
    pub fn with_poster(mut self, poster: Arc<dyn PartsPoster>) -> Self {
        self.poster = Some(poster);
        self
    }

    /// Whether this host can post: both seams wired in.
    fn wired(&self) -> bool {
        self.artifacts.is_some() && self.poster.is_some()
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["attach"];

    /// The `attach` tool, as the model sees it.
    fn definition() -> ToolDef {
        ToolDef::new(
            "attach",
            "Post a kept artifact in chat as a file attachment, as its own message ahead of your \
             answer. place: the place address, copied as addresses are given (discord:#123); a \
             task's place posts at the place it forked from. artifact: an artifact id as \
             artifact_put and artifact_list give (16 hex characters), or a list of them to post \
             together in one message (at most 10). name: what to call the file instead of the \
             name it was kept under (one artifact only). text: a caption to post with the file. \
             The surface attaches what it can — Discord uploads the bytes as a real attachment \
             within its size limit — and names the file in text where it cannot (over the \
             limit, or on a text-only surface), so over-limit is handed off, not an error. \
             Returns JSON saying what was posted: the place, the new message's address, and each \
             file's id, name, size and type. Keeping a file with artifact_put shows it to no \
             one; this is how it reaches the chat.",
            json!({
                "type": "object",
                "properties": {
                    "place": { "type": "string" },
                    "artifact": { "type": ["string", "array"], "items": { "type": "string" } },
                    "name": { "type": "string" },
                    "text": { "type": "string" }
                },
                "required": ["place", "artifact"]
            }),
        )
    }

    /// `attach`: fetch every named artifact first — so an unknown id refuses
    /// without anything posted — then post one message of an optional caption
    /// and the files' parts at the root place.
    #[tracing::instrument(name = "tool.attach", level = "debug", skip_all, fields(place))]
    async fn attach(&self, arguments: &Value) -> Result<Value> {
        // Tools are context-free: the model copies the place it works for,
        // exactly as `send` and `task` start do. A spawned task copies its
        // `<parent>/<ulid>` context, which no platform can address, so it
        // strips to the root place like progress does.
        let place = parent_place(place_of(arguments)?);
        let span = tracing::Span::current();
        span.record("place", place);
        let ids = artifact_ids(arguments)?;
        let rename = optional(arguments, "name");
        if ids.len() > 1 && rename.is_some() {
            return Err(Error::Tool(
                "`name` renames one file: with several artifacts it cannot say which rename \
                 is meant; attach them one by one to rename, or omit `name`"
                    .into(),
            ));
        }
        let source = self.artifacts.as_deref().ok_or_else(|| {
            Error::Tool("no artifact store is wired in, so there are no artifacts to attach".into())
        })?;
        let poster = self.poster.as_deref().ok_or_else(|| {
            Error::Tool("no poster is wired in, so a file cannot be posted to a place".into())
        })?;
        let mut fetched = Vec::with_capacity(ids.len());
        for id in &ids {
            let one = match source.artifact(id).await {
                Ok(Some(one)) => one,
                Ok(None) => {
                    return Err(Error::Tool(format!(
                        "there is no artifact {id}: artifact_put and artifact_list give ids as \
                         16 hex characters; nothing was posted"
                    )));
                }
                // The store's own refusal — a malformed id — passes through:
                // it already says what an id is.
                Err(Error::Tool(why)) => return Err(Error::Tool(why)),
                Err(error) => {
                    return Err(Error::Tool(format!(
                        "artifact {id} could not be read ({error}); nothing was posted"
                    )));
                }
            };
            fetched.push(one);
        }
        let mut parts = Vec::with_capacity(fetched.len() + 1);
        if let Some(caption) = optional(arguments, "text") {
            parts.push(Part::text(caption.to_string()));
        }
        let mut files = Vec::with_capacity(fetched.len());
        for (id, one) in ids.iter().zip(fetched) {
            // One artifact only carries a `name` override (refused above
            // with several); otherwise the name under which it was kept,
            // when it has one — a surface names an unnamed file itself.
            let name = rename.map(str::to_string).or_else(|| one.name.clone());
            files.push(json!({
                "id": id,
                "name": name.as_deref(),
                "size": one.bytes.len(),
                "content_type": one.content_type.as_deref(),
            }));
            parts.push(Part::file_bytes(name, one.content_type, one.bytes));
        }
        let sent = poster
            .post_parts(place, &parts)
            .await
            .map_err(|error| Error::Tool(format!("could not post to {place}: {error}")))?;
        Ok(json!({
            "place": place,
            "sent": sent,
            "files": files,
            "note": "the file parts were posted at that place; the surface attaches them \
                     where it can and names a file in text where it cannot (over its size \
                     limit, or on a text-only surface)",
        }))
    }
}

#[async_trait]
impl ToolHost for AttachTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.tools.definitions().await?;
        definitions.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        if self.wired() {
            definitions.push(Self::definition());
        }
        Ok(definitions)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        match name {
            "attach" => self.attach(arguments).await,
            other => self.tools.execute(other, arguments).await,
        }
    }
}

/// `place` from `arguments` — the address every other tool here takes —
/// trimmed, or why it is missing.
fn place_of(arguments: &Value) -> Result<&str> {
    optional(arguments, "place").ok_or_else(|| {
        Error::Tool(
            "`place` is required: the place address, copied as addresses are given, such as \
             `discord:#123`"
                .into(),
        )
    })
}

/// The `artifact` argument as ids: one id string, or a list of them to post
/// together in one message — the model's one-call batch, as `task` wait
/// takes its `tasks`. Blank entries, an empty list and a list over
/// [`MAX_FILES`] are refused by name, so nothing is fetched for them.
fn artifact_ids(arguments: &Value) -> Result<Vec<String>> {
    let refuse = || {
        Error::Tool(
            "`artifact` is an artifact id string, or a list of them: an id as artifact_put \
             and artifact_list give, 16 hex characters"
                .into(),
        )
    };
    match arguments.get("artifact") {
        Some(Value::String(id)) => match optional_text(id) {
            Some(id) => Ok(vec![id.to_string()]),
            None => Err(refuse()),
        },
        Some(Value::Array(items)) => {
            if items.is_empty() || items.len() > MAX_FILES {
                return Err(Error::Tool(format!(
                    "`artifact` lists at most {MAX_FILES} artifacts to post together; \
                     split the rest into another call"
                )));
            }
            items
                .iter()
                .map(|item| {
                    item.as_str()
                        .and_then(optional_text)
                        .map(str::to_string)
                        .ok_or_else(refuse)
                })
                .collect()
        }
        _ => Err(refuse()),
    }
}

/// The string argument `key`, when it is there and not blank.
fn optional<'a>(arguments: &'a Value, key: &str) -> Option<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .and_then(optional_text)
}

/// A string argument's text, trimmed, or `None` when it is blank.
fn optional_text(text: &str) -> Option<&str> {
    let text = text.trim();
    (!text.is_empty()).then_some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::Mutex;

    /// A host under this one that also claims `attach`: the wrapper's own
    /// must replace it when wired, and everything else must reach it.
    struct Inner;

    #[async_trait]
    impl ToolHost for Inner {
        async fn definitions(&self) -> Result<Vec<ToolDef>> {
            Ok(vec![
                ToolDef::new("attach", "the inner shadow", json!({})),
                ToolDef::new("other", "beside it", json!({})),
            ])
        }

        async fn execute(&self, name: &str, _arguments: &Value) -> Result<Value> {
            Ok(json!({ "inner": name }))
        }
    }

    /// Artifacts by id, with no database behind them.
    struct FakeArtifacts {
        kept: HashMap<String, Fetched>,
    }

    #[async_trait]
    impl ArtifactSource for FakeArtifacts {
        async fn artifact(&self, id: &str) -> Result<Option<Fetched>> {
            Ok(self.kept.get(id).cloned())
        }
    }

    /// A poster recording every (place, parts) it was handed.
    struct RecordingPoster {
        said: Mutex<Vec<(String, Vec<Part>)>>,
    }

    #[async_trait]
    impl PartsPoster for RecordingPoster {
        async fn post_parts(&self, place: &str, parts: &[Part]) -> Result<String, String> {
            self.said
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((place.to_string(), parts.to_vec()));
            Ok("#123/42".to_string())
        }
    }

    fn fetched(name: &str, content_type: &str, bytes: &[u8]) -> Fetched {
        Fetched {
            name: Some(name.to_string()),
            content_type: Some(content_type.to_string()),
            bytes: bytes.to_vec(),
        }
    }

    /// The wired host and its recording poster: the hello file and the
    /// data file kept, ready to attach.
    fn wired() -> (AttachTools, Arc<RecordingPoster>) {
        let poster = Arc::new(RecordingPoster {
            said: Mutex::new(Vec::new()),
        });
        let tools = AttachTools::new(Arc::new(Inner))
            .with_artifacts(Arc::new(FakeArtifacts {
                kept: HashMap::from([
                    (
                        "0123456789abcdef".to_string(),
                        fetched("hello.txt", "text/plain", b"hi"),
                    ),
                    (
                        "fedcba9876543210".to_string(),
                        fetched("data.json", "application/json", b"{}"),
                    ),
                ]),
            }))
            .with_poster(poster.clone());
        (tools, poster)
    }

    /// Regression (kaguya, 2026-12-14): the bot could keep a file it was
    /// asked for and then could not show it — no production path made an
    /// outbound file part. `attach` is that path: the artifact's bytes,
    /// name and type ride a file part to the place it is posted at.
    #[tokio::test]
    async fn an_artifact_posts_as_a_file_part_at_the_root_place() {
        let (tools, poster) = wired();
        let definitions = tools.definitions().await.expect("definitions");
        let names: Vec<&str> = definitions.iter().map(|tool| tool.name.as_str()).collect();
        assert_eq!(
            names.iter().filter(|name| **name == "attach").count(),
            1,
            "{names:?}"
        );
        assert!(names.contains(&"other"), "{names:?}");
        assert_eq!(
            tools.execute("other", &json!({})).await.expect("delegated"),
            json!({ "inner": "other" })
        );

        // A spawned task's context, as a task copying its place gives it:
        // the post lands at the root place it forked from, like progress.
        let task_place = "discord:#123/01M9T3DAZ8T5K6Z3E67D8V0H55";
        let posted = tools
            .execute(
                "attach",
                &json!({
                    "place": task_place,
                    "artifact": "0123456789abcdef",
                    "name": "renamed.txt",
                    "text": "here it is",
                }),
            )
            .await
            .expect("the artifact attaches");
        assert_eq!(posted["place"], json!("discord:#123"), "{posted}");
        assert_eq!(posted["sent"], json!("#123/42"), "{posted}");
        assert_eq!(
            posted["files"],
            json!([{
                "id": "0123456789abcdef",
                "name": "renamed.txt",
                "size": 2,
                "content_type": "text/plain",
            }]),
            "{posted}"
        );
        let said = poster.said.lock().unwrap().clone();
        assert_eq!(said.len(), 1, "one message posted: {said:?}");
        assert_eq!(said[0].0, "discord:#123", "posted at the root place");
        assert_eq!(
            said[0].1,
            vec![
                Part::text("here it is"),
                Part::file_bytes(
                    Some("renamed.txt".to_string()),
                    Some("text/plain".to_string()),
                    b"hi".to_vec(),
                ),
            ],
            "the caption rides with the artifact's bytes, name and type"
        );
    }

    #[tokio::test]
    async fn several_artifacts_post_together_in_one_message() {
        let (tools, poster) = wired();
        let posted = tools
            .execute(
                "attach",
                &json!({
                    "place": "discord:#123",
                    "artifact": ["0123456789abcdef", "fedcba9876543210"],
                }),
            )
            .await
            .expect("both attach");
        assert_eq!(
            posted["files"].as_array().expect("files").len(),
            2,
            "{posted}"
        );
        let said = poster.said.lock().unwrap().clone();
        assert_eq!(said.len(), 1, "one message, not one per file: {said:?}");
        assert_eq!(
            said[0].1,
            vec![
                Part::file_bytes(
                    Some("hello.txt".to_string()),
                    Some("text/plain".to_string()),
                    b"hi".to_vec(),
                ),
                Part::file_bytes(
                    Some("data.json".to_string()),
                    Some("application/json".to_string()),
                    b"{}".to_vec(),
                ),
            ],
            "each part carries its own artifact's bytes, name and type"
        );
    }

    #[tokio::test]
    async fn an_unknown_artifact_errors_without_posting_anything() {
        let (tools, poster) = wired();
        // The second id is unknown: fetching happens before posting, so even
        // the known first file is not posted on its own.
        let error = tools
            .execute(
                "attach",
                &json!({
                    "place": "discord:#123",
                    "artifact": ["0123456789abcdef", "0000000000000000"],
                }),
            )
            .await
            .expect_err("no such artifact");
        assert!(error.to_string().contains("0000000000000000"), "{error}");
        assert!(poster.said.lock().unwrap().is_empty(), "nothing was posted");
    }

    #[tokio::test]
    async fn without_a_poster_attach_is_not_advertised_and_refuses_by_name() {
        let tools = AttachTools::new(Arc::new(Inner)).with_artifacts(Arc::new(FakeArtifacts {
            kept: HashMap::new(),
        }));
        let definitions = tools.definitions().await.expect("definitions");
        assert!(
            definitions.iter().all(|tool| tool.name != "attach"),
            "not advertised without a poster"
        );
        let error = tools
            .execute(
                "attach",
                &json!({ "place": "discord:#123", "artifact": "0123456789abcdef" }),
            )
            .await
            .expect_err("no poster wired");
        assert!(error.to_string().contains("no poster"), "{error}");
    }
}
