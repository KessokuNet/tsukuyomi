//! Artifacts: a file kept past the message it came in with, on a SurrealDB bucket.
//!
//! The shape is the established one,
//! with the rows on this schema's typed client instead of a second connection:
//!
//! * **An artifact is its content.** The record's id is the first 16 hex characters of
//!   the bytes' sha256 and its key in the bucket is `<sha256[0..2]>/<sha256>`, so the
//!   same bytes put twice are one artifact — a retry after a crash, or a second person
//!   sending the same file, lands on the record already there and the first writer's
//!   name, `about`, `source` and `by` stay. Given a row, where its bytes are is
//!   computed from the digest, never stored, so a row cannot point at the wrong file.
//! * **The bytes go first.** [`Artifacts::put`] writes the object and then the record,
//!   so a failure leaves space nobody points at, never an id that finds nothing;
//!   [`Artifacts::delete`] is the mirror image, record first, then the object.
//! * **The record is the index.** [`Artifacts::list`] reads rows only and fetches no
//!   bytes. Rows carry metadata — name, content type, size, digest, `about`, `source`,
//!   `by`, `visibility` — and, for a text artifact, its text, which is what the fulltext
//!   index and the embedding sweep read (see `embedding.rs`); the bytes themselves are
//!   never in a row.
//! * **`visibility` is viewer-side (for now).** An artifact is `unlisted` by default
//!   (`0031`): absent from `tsukuyomi-web`'s list — [`Artifacts::list_listed`] reads
//!   only `visibility = listed` — but fully reachable by id and link, and
//!   [`Artifacts::list`] (the bot's `artifact_list`) still sees everything. `private`
//!   is reserved for owner-only access the OIDC slice will enforce; until then it
//!   behaves exactly as `unlisted`.
//! * **Nothing is deleted by age.** There is no lifecycle rule here: what a memory
//!   points at stays until `delete`.
//!
//! The bucket is the schema's, not this module's: `0029_artifact_bucket.surql` defines
//! `artifacts` over the server's global bucket, and this store only ever addresses
//! that one bucket, by [`BUCKET`]. Defining it lazily here, as a bucket client
//! does, would put a second copy of the backend beside the schema's; a server without
//! the bucket answers the file calls with that said plainly. File changes are not
//! transactional in SurrealDB, which is why the orderings above are spelled out per
//! call rather than wrapped in `BEGIN TRANSACTION`.
//!
//! Deliberately absent, as in the schema: per-viewer publishing (a share id of its
//! own, checked per viewer) and signed URLs — this crate publishes nothing. Where
//! a published URL lands is the separate `tsukuyomi-web` binary's business: it
//! reads through this API and serves the list and bytes read-only. The tools over
//! this API (`artifact_put` and its siblings) live with the
//! memory tools in the `tsukuyomi` crate, which is where prompts are built; this
//! crate owns the store and never builds one. Beside put/get/list/delete it offers
//! the linkage those tools and the A2A wire need: [`Artifacts::link`] writes the
//! `carried` edge from a message to a file, [`Artifacts::latest_entry`] names the
//! message a put lands on, and [`Artifacts::for_conversation`] reads a
//! conversation's carried artifacts back.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::{Bytes, Datetime, RecordId, Value};
use tsukuyomi_core::{Error, Result};

use crate::model::{Artifact, ArtifactVisibility};
use crate::typed::TypedStore;

/// The bucket the schema defines (`0029_artifact_bucket.surql`) and every file call
/// addresses.
pub const BUCKET: &str = "artifacts";

/// The largest artifact: the bytes are held in memory to be hashed and again to be
/// sent.
pub const MAX_ARTIFACT_BYTES: usize = 64 * 1024 * 1024;

/// What [`Artifacts::put`] is asked to keep, beside the bytes themselves.
#[derive(Debug, Clone, Copy, Default)]
pub struct Put<'a> {
    /// The bytes. Hashed here; the caller never names a digest or a key.
    pub bytes: &'a [u8],
    /// What to call it; a path's file name is taken from it when it is one. Absent
    /// when the put has no name.
    pub name: Option<&'a str>,
    /// When the name does not say; inferred from the name's extension otherwise.
    pub content_type: Option<&'a str>,
    /// What it is, in the putter's words, so a later `list` can find it.
    pub about: Option<&'a str>,
    /// Where it came from: a message address, a task, a URL.
    pub source: Option<&'a str>,
    /// Who put it: a person address, a task, or the bot itself.
    pub by: Option<&'a str>,
    /// Its visibility tag. `Unlisted` by default: reachable by link/id,
    /// absent from the viewer list, still visible to the bot's
    /// `artifact_list`. `Listed` also publishes it into the viewer list;
    /// `Private` is reserved for owner-only access (OIDC follow-up) and
    /// behaves as `Unlisted` until then.
    pub visibility: ArtifactVisibility,
}

/// A [`Put`](Artifacts::put) the store kept, or found already kept.
#[derive(Debug, Clone, PartialEq)]
pub struct KeptArtifact {
    pub artifact: Artifact,
    /// False when the same bytes were already kept: the first writer's record.
    pub created: bool,
}

/// One artifact's record and its bytes, as [`Artifacts::get`] reads them.
#[derive(Debug, Clone, PartialEq)]
pub struct Got {
    pub artifact: Artifact,
    pub bytes: Vec<u8>,
}

/// The artifact store over one typed connection, as `Traces` is over its own.
#[derive(Debug, Clone)]
pub struct Artifacts {
    store: TypedStore<Any>,
}

impl Artifacts {
    /// Artifacts in `db`'s database, in the bucket the schema defines there.
    pub fn new(db: Surreal<Any>) -> Self {
        Self {
            store: TypedStore::new(db),
        }
    }

    /// Keep `input.bytes` as an artifact. The object is written before the record (see
    /// the module docs), so a failure here never leaves a record pointing at bytes
    /// that are not there.
    pub async fn put(&self, input: Put<'_>) -> Result<KeptArtifact> {
        let bytes = input.bytes;
        if bytes.len() > MAX_ARTIFACT_BYTES {
            return Err(Error::Tool(format!(
                "{} bytes is over the {MAX_ARTIFACT_BYTES} an artifact may be",
                bytes.len()
            )));
        }
        let sha256 = digest(bytes);
        let key = key_of_content(&sha256);
        let record = RecordId::new(Artifact::TABLE, key.clone());

        let existing = self
            .store
            .select::<Artifact>(record.clone())
            .await?;
        if let Some(row) = &existing
            && row.sha256 != sha256
        {
            // Two different byte strings whose digests share their first 16 hex
            // characters would be one record here. Refuse rather than repoint
            // the id at other bytes: every citation of it would silently change.
            return Err(Error::Store(format!(
                "artifact {key} already holds different bytes (sha256 {}), so this put would collide with it",
                row.sha256
            )));
        }
        let created = existing.is_none();

        self.file_put(&content_key(&sha256), bytes).await?;

        let name = given(input.name).map(|name| {
            std::path::Path::new(&name)
                .file_name()
                .map(|file| file.to_string_lossy().into_owned())
                .unwrap_or(name)
        });
        let content_type = given(input.content_type)
            .or_else(|| name.as_deref().map(content_type_of).map(str::to_string))
            .unwrap_or_else(|| "application/octet-stream".to_string());
        // The text column, when the bytes are text: what fulltext and the embedding
        // sweep read. `from_utf8` is the test of "is text" — bytes that are not
        // valid UTF-8 are opaque, and their row says so by holding no text.
        let text = std::str::from_utf8(bytes).ok().map(str::to_string);

        // First writer wins, field by field (`??` keeps what is there): a second put
        // of the same bytes returns the record the first put wrote, provenance and
        // all, and only `size`/`sha256` — the same by construction — are restated.
        let mut response = self
            .store
            .client()
            .query(
                "UPSERT type::record('artifact', $key) SET \
                     sha256 = $sha256, size = $size, \
                     content_type = content_type ?? $content_type, \
                     name = name ?? $name, \
                     about = about ?? $about, \
                     source = source ?? $source, \
                     by = by ?? $by, \
                     visibility = visibility ?? $visibility, \
                     text = text ?? $text \
                 RETURN AFTER;",
            )
            .bind(("key", key))
            .bind(("sha256", sha256))
            .bind(("size", bytes.len() as i64))
            .bind(("content_type", Some(content_type)))
            .bind(("name", name))
            .bind(("about", given(input.about)))
            .bind(("source", given(input.source)))
            .bind(("by", given(input.by)))
            .bind(("visibility", visibility_tag(input.visibility)))
            .bind(("text", text))
            .await
            .map_err(store_err("keeping the artifact"))?;
        response = response.check().map_err(store_err("keeping the artifact"))?;
        let rows: Vec<Artifact> = response
            .take(0)
            .map_err(store_err("keeping the artifact"))?;
        let artifact = rows
            .into_iter()
            .next()
            .ok_or_else(|| Error::Store("the database kept the artifact but said nothing".into()))?;
        Ok(KeptArtifact { artifact, created })
    }

    /// One artifact's record and bytes, or `None` when no artifact has this id. A
    /// record whose bytes are gone, or whose bytes no longer hash to its digest, is
    /// an error rather than an answer: the id is a function of the bytes, so serving
    /// other bytes under it would corrupt every citation of it.
    pub async fn get(&self, id: &str) -> Result<Option<Got>> {
        let key = key_of(id)?;
        let record = RecordId::new(Artifact::TABLE, key.clone());
        let Some(artifact) = self.store.select::<Artifact>(record).await? else {
            return Ok(None);
        };
        let Some(bytes) = self.file_get(&content_key(&artifact.sha256)).await? else {
            return Err(Error::Store(format!(
                "artifact {key} is indexed but its bytes are gone from bucket {BUCKET}"
            )));
        };
        if digest(&bytes) != artifact.sha256 {
            return Err(Error::Store(format!(
                "artifact {key} is indexed but the bytes in bucket {BUCKET} no longer hash to its sha256"
            )));
        }
        Ok(Some(Got { artifact, bytes }))
    }

    /// One artifact's record only — no bytes fetched, no hash checked — or
    /// `None` when no artifact has this id. What the viewer's metadata route
    /// and its HTML-at-`/view/{id}` decision read: both need the row (type,
    /// name, `visibility`) and neither should pay for the bytes to learn it. A
    /// record whose bytes are gone still answers here; [`Artifacts::get`] is
    /// the read that refuses that.
    pub async fn record(&self, id: &str) -> Result<Option<Artifact>> {
        let key = key_of(id)?;
        let record = RecordId::new(Artifact::TABLE, key);
        self.store.select::<Artifact>(record).await
    }

    /// What artifacts exist, newest first, without fetching any bytes: `about`
    /// keeps only those whose name or description contains it (case-insensitive),
    /// `since` only those first kept on or after it. `limit` is held to 1..=100 here.
    pub async fn list(
        &self,
        about: Option<&str>,
        since: Option<DateTime<Utc>>,
        limit: usize,
    ) -> Result<Vec<Artifact>> {
        self.list_filtered(about, since, None, limit).await
    }

    /// The viewer-side list: only artifacts with `visibility = listed`
    /// (`0031`) — `unlisted` and `private` never appear — newest first,
    /// `about` as [`Artifacts::list`] reads it. They are absent here and
    /// nowhere else — the bot's
    /// [`Artifacts::list`] above is unfiltered, deliberately: this filter
    /// exists so the public viewer does not become a catalogue of everything
    /// the bot kept, not so the bot forgets any of it.
    pub async fn list_listed(&self, about: Option<&str>, limit: usize) -> Result<Vec<Artifact>> {
        self.list_filtered(about, None, Some(ArtifactVisibility::Listed), limit)
            .await
    }

    /// [`Artifacts::list`]'s query, with the `visibility` filter the viewer
    /// adds: `None` reads every artifact (the bot), `Some(tag)` only that tag.
    async fn list_filtered(
        &self,
        about: Option<&str>,
        since: Option<DateTime<Utc>>,
        visibility: Option<ArtifactVisibility>,
        limit: usize,
    ) -> Result<Vec<Artifact>> {
        let mut response = self
            .store
            .client()
            .query(
                "SELECT * FROM artifact \
                 WHERE ($about = NONE OR string::lowercase(about ?? \"\") CONTAINS $about \
                        OR string::lowercase(name ?? \"\") CONTAINS $about) \
                   AND ($since = NONE OR at >= $since) \
                   AND ($visibility = NONE OR visibility = $visibility) \
                 ORDER BY at DESC LIMIT $limit;",
            )
            .bind(("about", given(about).map(|text| text.to_lowercase())))
            .bind(("since", since.map(Datetime::from)))
            .bind(("visibility", visibility.map(visibility_tag)))
            .bind(("limit", limit.clamp(1, 100) as i64))
            .await
            .map_err(store_err("listing artifacts"))?;
        response = response.check().map_err(store_err("listing artifacts"))?;
        response
            .take(0)
            .map_err(store_err("listing artifacts"))
    }

    /// Remove an artifact: its `carried` links, its record, then its bytes — that
    /// order, so a failure midway leaves space nobody points at rather than an id
    /// that finds nothing (and says so). `None` when there was no such artifact.
    pub async fn delete(&self, id: &str) -> Result<Option<Artifact>> {
        let key = key_of(id)?;
        let record = RecordId::new(Artifact::TABLE, key.clone());
        if self.store.select::<Artifact>(record.clone()).await?.is_none() {
            return Ok(None);
        }
        let mut response = self
            .store
            .client()
            .query("DELETE carried WHERE out = $rec; DELETE $rec RETURN BEFORE;")
            .bind(("rec", record))
            .await
            .map_err(store_err("removing the artifact"))?;
        response = response.check().map_err(store_err("removing the artifact"))?;
        let rows: Vec<Artifact> = response
            .take(1)
            .map_err(store_err("removing the artifact"))?;
        let removed = rows
            .into_iter()
            .next()
            .ok_or_else(|| Error::Store("the database removed the artifact but said nothing".into()))?;
        self.file_delete(&content_key(&removed.sha256)).await.map_err(|error| {
            Error::Store(format!(
                "the record for artifact {key} is removed but its bytes are not ({error})"
            ))
        })?;
        Ok(Some(removed))
    }

    /// Link `artifact` to the message `entry`: `entry->carried->artifact`, the
    /// schema's "a message carried this file" (0005). Idempotent — linking the
    /// same pair again writes nothing — so a retried put after a crash does not
    /// stack duplicate edges. `at` is the schema's readonly default, so the edge
    /// is written bare, as `RELATE $a->about->$b` is written for memories.
    pub async fn link(&self, entry: RecordId, artifact: RecordId) -> Result<()> {
        let mut response = self
            .store
            .client()
            .query(
                "SELECT VALUE id FROM carried WHERE in = $entry AND out = $artifact LIMIT 1;",
            )
            .bind(("entry", entry.clone()))
            .bind(("artifact", artifact.clone()))
            .await
            .map_err(store_err("reading the carried links"))?;
        let linked: Vec<RecordId> = response
            .take(0)
            .map_err(store_err("reading the carried links"))?;
        if !linked.is_empty() {
            return Ok(());
        }
        // The bare edge, through the SDK's relation insert with only the
        // endpoints in the payload: `at` is the schema's readonly default,
        // filled by the server as the bare `RELATE` filled it, never by a
        // client clock here.
        let mut link = surrealdb::types::Object::new();
        link.insert("in", entry);
        link.insert("out", artifact);
        let _: Vec<surrealdb::types::Value> = self
            .store
            .client()
            .insert(crate::model::Carried::TABLE)
            .relation(link)
            .await
            .map_err(store_err("linking the artifact to its message"))?;
        Ok(())
    }

    /// The latest entry of the conversation `key`: the message a put during a
    /// turn links to. Entries are written by the loop's saves, so mid-turn this
    /// is the last message already stored — the brief's or an earlier step's,
    /// never the in-progress answer, which has no row yet. `None` when the
    /// conversation is unknown or has no entries.
    pub async fn latest_entry(&self, key: &str) -> Result<Option<RecordId>> {
        let Some(conversation) = self.conversation_id(key).await? else {
            return Ok(None);
        };
        let mut response = self
            .store
            .client()
            .query(
                "SELECT VALUE id FROM entry WHERE conversation = $c ORDER BY seq DESC LIMIT 1;",
            )
            .bind(("c", conversation))
            .await
            .map_err(store_err("finding the conversation's latest entry"))?;
        let rows: Vec<RecordId> = response
            .take(0)
            .map_err(store_err("finding the conversation's latest entry"))?;
        Ok(rows.into_iter().next())
    }

    /// The artifacts the conversation `key` carried, in the order its messages
    /// first carried them, each once. One conversation is one task's or one
    /// chat's transcript, so this is every `carried` edge from its entries —
    /// the brief's through the result's. Rows only, no bytes; [`Artifacts::get`]
    /// fetches (and hash-checks) any one of them. An unknown conversation has
    /// carried nothing.
    pub async fn for_conversation(&self, key: &str) -> Result<Vec<Artifact>> {
        let Some(conversation) = self.conversation_id(key).await? else {
            return Ok(Vec::new());
        };
        let mut response = self
            .store
            .client()
            .query(
                "SELECT VALUE out FROM carried \
                 WHERE in IN (SELECT VALUE id FROM entry WHERE conversation = $c) \
                 ORDER BY at ASC;",
            )
            .bind(("c", conversation))
            .await
            .map_err(store_err("reading the conversation's carried artifacts"))?;
        let linked: Vec<RecordId> = response
            .take(0)
            .map_err(store_err("reading the conversation's carried artifacts"))?;
        let mut artifacts = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for record in linked {
            if !seen.insert(record.clone()) {
                continue;
            }
            if let Some(row) = self.store.select::<Artifact>(record).await? {
                artifacts.push(row);
            }
        }
        Ok(artifacts)
    }

    /// The conversation row for `key`, or `None` when there is none. Read-only:
    /// unlike the run store, this module never creates a conversation — a put
    /// naming an unknown place links nowhere and says so, rather than
    /// inventing a transcript to link into.
    async fn conversation_id(&self, key: &str) -> Result<Option<RecordId>> {
        let mut response = self
            .store
            .client()
            .query("SELECT VALUE id FROM conversation WHERE key = $key LIMIT 1;")
            .bind(("key", key.to_string()))
            .await
            .map_err(store_err("finding the conversation"))?;
        let rows: Vec<RecordId> = response.take(0).map_err(store_err("finding the conversation"))?;
        Ok(rows.into_iter().next())
    }

    /// Write `bytes` at `key` in the bucket. A file change takes effect at once and
    /// is not part of any transaction, so this is its own statement, never folded
    /// into one with the record's.
    async fn file_put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        self.store
            .client()
            .query("file::put(type::file($bucket, $key), $bytes);")
            .bind(("bucket", BUCKET.to_string()))
            .bind(("key", format!("/{key}")))
            .bind(("bytes", Bytes::from(bytes.to_vec())))
            .await
            .map_err(store_err("writing the artifact's bytes"))?
            .check()
            .map_err(store_err("writing the artifact's bytes"))?;
        Ok(())
    }

    /// The bytes at `key`, or `None` when there is no file there — `file::get`
    /// answers `NONE` for a missing file, which the caller above reads as the
    /// record's bytes being gone, a different thing from the bucket not answering.
    async fn file_get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut response = self
            .store
            .client()
            .query("file::get(type::file($bucket, $key));")
            .bind(("bucket", BUCKET.to_string()))
            .bind(("key", format!("/{key}")))
            .await
            .map_err(store_err("reading the artifact's bytes"))?;
        response = response.check().map_err(store_err("reading the artifact's bytes"))?;
        let held: Value = response
            .take(0)
            .map_err(store_err("reading the artifact's bytes"))?;
        match held {
            Value::Bytes(bytes) => Ok(Some(bytes.into_inner().to_vec())),
            Value::None => Ok(None),
            other => Err(Error::Store(format!(
                "reading the artifact's bytes: the bucket answered {other:?}"
            ))),
        }
    }

    /// Remove the file at `key`. A key that is not there is already deleted, so it
    /// is not an error here or in the server.
    async fn file_delete(&self, key: &str) -> Result<()> {
        self.store
            .client()
            .query("file::delete(type::file($bucket, $key));")
            .bind(("bucket", BUCKET.to_string()))
            .bind(("key", format!("/{key}")))
            .await
            .map_err(store_err("removing the artifact's bytes"))?
            .check()
            .map_err(store_err("removing the artifact's bytes"))?;
        Ok(())
    }
}

fn store_err(what: &'static str) -> impl Fn(surrealdb::Error) -> Error {
    move |error| Error::Store(format!("{what}: {error}"))
}

/// The hex sha256 of `bytes`: an artifact's content address, computed the same way
/// `crypto::sha256` computes it in SurrealQL.
fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// An artifact id: the first 16 hex characters of its sha256, which is also its
/// record key — short enough for a memory to hold.
fn key_of_content(sha256: &str) -> String {
    sha256[..16].to_string()
}

/// A file's key in the bucket, from its digest: `<sha256[0..2]>/<sha256>`, so the
/// bucket listing fans out by prefix instead of one flat directory.
fn content_key(sha256: &str) -> String {
    format!("{}/{sha256}", &sha256[..2])
}

/// An id as a person or a model writes it — bare, or as the record's own
/// `artifact:<id>` — or a refusal saying what one is, as the memory tools refuse
/// a `forget` id that is not one.
fn key_of(id: &str) -> Result<String> {
    let bare = id.trim();
    let bare = bare.strip_prefix("artifact:").unwrap_or(bare);
    let bare = bare.trim_matches(['`', '⟨', '⟩']);
    let bare = bare.to_ascii_lowercase();
    let sixteen_hex = bare.len() == 16
        && bare.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if sixteen_hex {
        Ok(bare)
    } else {
        Err(Error::Tool(format!(
            "`{id}` is not an artifact id: 16 hex characters, as a put and a list give"
        )))
    }
}

/// A given string argument, trimmed, or `None` when it was absent or blank — the
/// memory tools' reading of their own arguments, applied to a put's fields.
fn given(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// A visibility tag as the schema spells it (`0031`'s literal union), for
/// binding: the enum the caller holds, the string the row stores.
fn visibility_tag(visibility: ArtifactVisibility) -> &'static str {
    match visibility {
        ArtifactVisibility::Listed => "listed",
        ArtifactVisibility::Unlisted => "unlisted",
        ArtifactVisibility::Private => "private",
    }
}

/// A content type from a file's extension, for the common ones; the rest is opaque
/// bytes, typed as such.
fn content_type_of(name: &str) -> &'static str {
    let extension = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match extension.as_str() {
        "txt" => "text/plain",
        "md" | "markdown" => "text/markdown",
        "tex" => "text/x-latex",
        "json" => "application/json",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "mp3" => "audio/mpeg",
        "mp4" => "video/mp4",
        _ => "application/octet-stream",
    }
}