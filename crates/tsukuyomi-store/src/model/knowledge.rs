//! What the agent knows on purpose, and what recall searches.
//!
//! Mirrors `database/schema/0005_knowledge.surql`, as `0029_artifact_bucket.surql`
//! reshapes its `artifact` table. `Embedding` is the table
//! `rig-surrealdb` reads; the crate's own writer cannot fill it (see `docs/storage.md`), so
//! this type is the write path as well as the read one.

use surrealdb::types::{Datetime, RecordId, SurrealValue};

/// `memory` — a fact kept on purpose, in its own words.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Memory {
    pub id: Option<RecordId>,
    /// The fact, self-contained: a later page reads it with nothing around it.
    pub text: String,
    pub kind: MemoryKind,
    /// True when the text is a quotation of what someone said, commands and all.
    pub quoted: bool,
    pub at: Datetime,
    /// The memory that replaced this one. A filter ("still true") on every read.
    pub superseded_by: Option<RecordId>,
}

impl Memory {
    pub const TABLE: &'static str = "memory";
}

/// `memory.kind`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum MemoryKind {
    Identity,
    Preference,
    Goal,
    Project,
    Decision,
    Technical,
    Relationship,
    Routine,
    Lesson,
    Work,
    Fact,
}

/// `about` — who or what a memory is about.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct About {
    pub id: Option<RecordId>,
    pub r#in: RecordId,
    /// A person, a place or a conversation.
    pub r#out: RecordId,
    pub at: Datetime,
}

impl About {
    pub const TABLE: &'static str = "about";
}

/// `cited` — the message a memory was taken from.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Cited {
    pub id: Option<RecordId>,
    pub r#in: RecordId,
    pub r#out: RecordId,
    pub at: Datetime,
}

impl Cited {
    pub const TABLE: &'static str = "cited";
}

/// `artifact.visibility` (`0031_artifact_visibility`): whether the viewer
/// lists it, and — once the OIDC slice enforces it — who may reach it at all.
/// Today only `Listed` appears in the viewer list; `Unlisted` (the default)
/// and `Private` (reserved for owner-only) are reached by link/id only, and
/// the bot's `artifact_list` sees every value regardless.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum ArtifactVisibility {
    Listed,
    #[default]
    Unlisted,
    Private,
}

/// `artifact` — a file kept past the message it came in with.
///
/// The row is metadata only: no blob bytes, and no pointer columns either. The bytes
/// are in the `artifacts` bucket `0029_artifact_bucket.surql` defines, at the key
/// `<sha256[0..2]>/<sha256>`, and this record's id is the first 16 hex characters of
/// the digest — so given the row, where its bytes are is computed, never stored, and
/// cannot disagree with the row. [`crate::Artifacts`] is the writer and reader.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Artifact {
    pub id: Option<RecordId>,
    /// What to call it, as the put named it; `None` when no name was given.
    pub name: Option<String>,
    pub content_type: Option<String>,
    /// Bytes.
    pub size: i64,
    /// Hex digest of the bytes; unique, so the same file put twice is one artifact.
    pub sha256: String,
    /// What it is, in the words of whoever put it.
    pub about: Option<String>,
    /// Where it came from: a message address, a task, a URL.
    pub source: Option<String>,
    /// Who put it: a person address, a task, or the bot itself.
    pub by: Option<String>,
    /// Its visibility tag (`0031_artifact_visibility`): `unlisted` by
    /// default — reachable by link/id, absent from `tsukuyomi-web`'s list.
    /// The bot's `artifact_list` sees it either way.
    pub visibility: ArtifactVisibility,
    /// The text, when the artifact is text: what fulltext and the embedding read.
    pub text: Option<String>,
    pub at: Datetime,
}

impl Artifact {
    pub const TABLE: &'static str = "artifact";
}

/// `carried` — a message carried this file.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Carried {
    pub id: Option<RecordId>,
    pub r#in: RecordId,
    pub r#out: RecordId,
    pub at: Datetime,
}

impl Carried {
    pub const TABLE: &'static str = "carried";
}

/// `embedding` — one embedded text, in the shape `rig-surrealdb` reads, linked to the record
/// it indexes.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Embedding {
    pub id: Option<RecordId>,
    /// The record this text came from. Required: an embedded row that points at nothing is
    /// not recallable.
    pub source: RecordId,
    /// Which text of that record this is, and which chunk: `text`, `about`, `text#3`.
    pub column: String,
    /// Computed by the database from `source`; whatever a struct carries is replaced.
    pub kind: String,
    /// The serialised document, which the crate reads and deserialises as JSON.
    pub document: String,
    /// The text that was embedded, verbatim.
    pub embedded_text: String,
    /// 1024 floats, `embed.qwen3`, cosine. The index enforces the dimension.
    pub embedding: Vec<f64>,
    /// Which model produced the vector; mixed models in one table are meaningless.
    pub model: String,
    /// sha256 of `embedded_text`: unchanged text is not re-embedded.
    pub hash: String,
    pub at: Datetime,
}

impl Embedding {
    pub const TABLE: &'static str = "embedding";

    /// The dimension the `embed.qwen3` worker produces and the index pins.
    pub const DIMENSION: usize = 1024;
}
