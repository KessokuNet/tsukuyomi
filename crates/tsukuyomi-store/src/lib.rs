//! SurrealDB as the place a tsukuyomi turn survives a restart.
//!
//! Two records per conversation, both keyed by the conversation's id:
//!
//! * `tsukuyomi_run` — the run in flight, as the opaque text of a
//!   [`Checkpoint`](tsukuyomi_core::Checkpoint). It is kept as rig wrote it rather than
//!   spread over columns: rig versions its own format (`RUN_FORMAT`) and refuses a run
//!   from another version *by name*, which only works if nothing between here and there has
//!   reinterpreted the bytes.
//! * `tsukuyomi_conversation` — the finished turns' messages, which the loop owns (a rig
//!   run is one turn; a conversation is many).
//!
//! [`RunStore::load`] reads the pair in one request and [`RunStore::save`] writes it in
//! one, because the trait's unit is the pair: a turn that ends clears the run *and* appends
//! its messages, and half of that is either a lost turn or a repeated one.
//!
//! # Two stores, two shapes
//!
//! The schema the rewrite is moving to — `schema/migrations`, applied by `tsukuyomi migrate` —
//! is described as Rust types in [`model`], one type per table, and used through the three
//! calls in [`typed`]. That is the store to build on, and it talks to the server through the
//! official `surrealdb` 4.x SDK.
//!
//! [`SurrealRunStore`] above is the older pair store: two tables (`tsukuyomi_run`,
//! `tsukuyomi_conversation`) that the schema does not define, written with the checkpoint and
//! the message list as their only columns, over the HTTP `/sql` endpoint. It stays because the
//! loop is driven through it today and its behaviour is what `tests/resume.rs` proves; it is
//! the thing [`model`] will replace, not a second description of it. Nothing in this crate
//! writes one shape both ways.

pub mod embedding;
pub mod import;
pub mod memory;
pub mod pots;
pub mod schedule;
pub mod sweep;
pub mod model;
pub mod runs;
pub mod transaction;
pub mod trace;
pub mod transcript;
pub mod typed;
pub mod arrival;
pub mod rules;
pub mod outbox;
pub mod sessions;
pub mod verdict;
pub mod artifacts;
pub mod tasks;
pub mod ingress;
pub mod dreaming;
pub mod forms;

use std::fmt;

use async_trait::async_trait;
use rig_core::completion::Message;
use serde_json::Value;
use tsukuyomi_core::{Checkpoint, Error, Result, RunStore, Stored, TurnState};

pub use embedding::{DIMENSIONS, Pending};
pub use memory::{Hit, Kept, Memories, RELEVANCE_FLOOR};
pub use artifacts::{Artifacts, Got, KeptArtifact, Put};
pub use forms::Forms;
pub use arrival::Held;
pub use rules::Rule;
pub use outbox::Send;
pub use sessions::{Session, StoredResponse};
pub use ingress::Received;
pub use tasks::{Push, Task, Tasks};
pub use pots::Kept as KeptEdges;
pub use schedule::Schedule;
pub use sweep::Sweep;
pub use runs::TypedRunStore;
pub use transaction::{Committed, Slot, Transaction, transaction};
pub use typed::TypedStore;
pub use trace::{TracedEpisode, TracedSpan, Traces};
pub use dreaming::Dreaming;

/// Where a store is when nothing says otherwise: the deployment's local
/// server, over WebSocket. A checkout points elsewhere in `tsukuyomi.toml`;
/// the environment still wins over both. No `/rpc` path is written: the
/// SDK's any-engine joins that endpoint itself for `ws`/`wss` URLs.
pub const DEFAULT_URL: &str = "ws://127.0.0.1:8000";

/// How long a query waits for the database when its caller names no wait of its own.
///
/// A request that never answers must fail, not hold the future that sent it: a task's
/// runner awaited its own `mark_working` on a database that had stopped answering and sat
/// `working` with no turn ever started — wedged, silent, and invisible until someone killed
/// it. Bounded here rather than at each call site because the next unbounded call is the
/// same bug, and 60s is generous enough for the slowest honest query on a loaded host.
pub const DEFAULT_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// The table a run in flight lives in.
pub const RUN_TABLE: &str = "tsukuyomi_run";
/// The table a conversation lives in.
pub const CONVERSATION_TABLE: &str = "tsukuyomi_conversation";

/// How to authenticate to the server.
#[derive(Clone)]
pub enum Auth {
    /// `Authorization: Basic <base64 of user:pass>`, already encoded.
    BasicBase64(String),
    /// `Authorization: Basic` from a user and password, encoded here.
    Basic { user: String, password: String },
    /// `Authorization: Bearer <token>`.
    Bearer(String),
}

impl Auth {
    /// The header value this auth sends.
    pub fn header(&self) -> String {
        match self {
            Self::BasicBase64(encoded) => format!("Basic {encoded}"),
            Self::Basic { user, password } => {
                format!("Basic {}", base64(&format!("{user}:{password}")))
            }
            Self::Bearer(token) => format!("Bearer {token}"),
        }
    }

    /// Read an auth from a legacy-style value: an already-encoded Basic credential, a
    /// `user:password`, or a token with a scheme in front of it.
    pub fn from_secret(secret: &str) -> Self {
        let secret = secret.trim();
        if let Some(encoded) = secret.strip_prefix("Basic ") {
            return Self::BasicBase64(encoded.trim().to_string());
        }
        if let Some(token) = secret.strip_prefix("Bearer ") {
            return Self::Bearer(token.trim().to_string());
        }
        if let Some((user, password)) = secret.split_once(':') {
            return Self::Basic {
                user: user.to_string(),
                password: password.to_string(),
            };
        }
        Self::BasicBase64(secret.to_string())
    }
}

// A secret in a debug print is a secret in a log.
impl fmt::Debug for Auth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Auth([redacted])")
    }
}

/// Where the store is and who it is.
#[derive(Debug, Clone)]
pub struct SurrealConfig {
    /// The server, such as `ws://127.0.0.1:8000`: the typed store's
    /// transport, WebSocket. An `http://`/`https://` URL still works for
    /// the typed store (the any-engine picks by scheme), and the pair
    /// store derives its HTTP base from either form — see
    /// [`SurrealConfig::http_url`].
    pub url: String,
    /// The namespace.
    pub namespace: String,
    /// The database.
    pub database: String,
    /// Who the store is.
    pub auth: Auth,
}

impl SurrealConfig {
    /// The configuration the legacy runtime itself uses, from the environment: `SURREAL_URL` (default
    /// `ws://127.0.0.1:8000`), `SURREAL_NS` and `SURREAL_DB` (default
    /// `kaguya`), and `SURREALDB_AUTH` (or `SURREAL_AUTH`) for the credential — the same
    /// variable name `/var/lib/kaguya/.pots/secrets/surrealdb-kaguya.env` holds.
    pub fn from_env() -> Result<Self> {
        let get = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let auth = get("SURREALDB_AUTH")
            .or_else(|| get("SURREAL_AUTH"))
            .ok_or_else(|| {
                Error::Store("no SURREALDB_AUTH (or SURREAL_AUTH) in the environment".to_string())
            })?;
        Ok(Self {
            url: get("SURREAL_URL").unwrap_or_else(|| DEFAULT_URL.to_string()),
            namespace: get("SURREAL_NS").unwrap_or_else(|| "kaguya".to_string()),
            database: get("SURREAL_DB").unwrap_or_else(|| "kaguya".to_string()),
            auth: Auth::from_secret(&auth),
        })
    }

    /// The HTTP base the pair store's `/sql` endpoint hangs off this URL.
    ///
    /// `url` is the typed store's WebSocket address; the pair store talks
    /// reqwest (see [`SurrealRunStore`]), so the scheme maps `ws` ->
    /// `http` and `wss` -> `https`, and a `/rpc` suffix — the path the SDK
    /// joins for itself, written by hand in some deployment — comes off.
    /// An `http://`/`https://` URL is its own base, unchanged apart from a
    /// trailing slash, so a deployment that still configures HTTP needs
    /// no second address. This is the one place that derivation is done:
    /// nothing else in either store munges the URL.
    pub fn http_url(&self) -> String {
        let url = self.url.trim().trim_end_matches('/');
        let Some((scheme, rest)) = url.split_once("://") else {
            return url.to_string();
        };
        let http_scheme = match scheme {
            "ws" => "http",
            "wss" => "https",
            other => other,
        };
        let rest = if matches!(scheme, "ws" | "wss") {
            rest.strip_suffix("/rpc").unwrap_or(rest)
        } else {
            rest
        };
        format!("{http_scheme}://{rest}")
    }
}

/// A [`RunStore`] in SurrealDB.
#[derive(Debug, Clone)]
pub struct SurrealRunStore {
    client: reqwest::Client,
    config: SurrealConfig,
}

impl SurrealRunStore {
    /// A store for `config`.
    pub fn new(config: SurrealConfig) -> Self {
        Self {
            client: reqwest::Client::new(),
            config,
        }
    }

    /// A store configured from the environment; see [`SurrealConfig::from_env`].
    pub fn from_env() -> Result<Self> {
        Ok(Self::new(SurrealConfig::from_env()?))
    }

    /// Run SurrealQL and fail on the first statement that did not succeed.
    ///
    /// The same door [`RunStore::save`] uses, opened for the statements that are not a save:
    /// `tsukuyomi migrate` applies each migration file through this, with its ledger row in
    /// the same body so the two are one transaction.
    pub async fn execute(&self, query: &str) -> Result<Value> {
        self.query(query).await
    }

    /// The addresses of the places this bot answers in on `channel`, oldest first.
    ///
    /// A `place` row is how a bot is invited somewhere: a Discord channel it was added to, a
    /// Delta thread it was asked to answer in. What the surfaces are is the table's business,
    /// so the platform asks for its own channel and nothing else.
    pub async fn places(&self, channel: &str) -> Result<Vec<String>> {
        let answer = self
            .query(&format!(
                "SELECT address FROM place WHERE channel = {} ORDER BY at;",
                serde_json::json!(channel)
            ))
            .await?;
        Ok(answer
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| row["address"].as_str().map(str::to_string))
            .collect())
    }

    /// Record that this bot answers in `address` on `channel`, when it does not know already.
    ///
    /// Idempotent: a place the bot is already in is left alone, so an agent asking twice is
    /// not an error and does not move the row.
    pub async fn visit(&self, address: &str, channel: &str, kind: &str) -> Result<()> {
        let existing = self
            .query(&format!(
                "SELECT id FROM place WHERE address = {};",
                serde_json::json!(address)
            ))
            .await?;
        if existing.as_array().is_some_and(|rows| !rows.is_empty()) {
            return Ok(());
        }
        self.query(&format!(
            "CREATE place SET address = {}, channel = {}, kind = {};",
            serde_json::json!(address),
            serde_json::json!(channel),
            serde_json::json!(kind)
        ))
        .await?;
        Ok(())
    }

    /// Stop counting `address` as a place this bot answers in.
    pub async fn forget(&self, address: &str) -> Result<()> {
        self.query(&format!(
            "DELETE place WHERE address = {};",
            serde_json::json!(address)
        ))
        .await?;
        Ok(())
    }

    /// Run SurrealQL and return the last statement's result.
    ///
    /// The endpoint takes the query as the body, with no separate variable mechanism, so
    /// every value is written into the query as a JSON literal — which is also valid
    /// SurrealQL — rather than interpolated by hand.
    async fn query(&self, query: &str) -> Result<Value> {
        let statements = self.request(query, &[], None).await?;
        let mut last = Value::Null;
        for statement in statements {
            if statement.status != "OK" {
                // A failing statement answers with the reason in `result` (a string) or in
                // `details`; either way the whole statement is the useful report.
                let reason = match &statement.result {
                    Value::String(text) => text.clone(),
                    other => other.to_string(),
                };
                return Err(Error::Store(format!(
                    "SurrealDB refused a statement: {reason}"
                )));
            }
            last = statement.result;
        }
        Ok(last)
    }
}

#[async_trait]
impl RunStore for SurrealRunStore {
    async fn load(&self, conversation: &str) -> Result<Stored> {
        // One request each, and the run first: a process that finds a run in flight has
        // the history to resume it with one read behind, not a second round trip.
        let run = self
            .query(&format!(
                "SELECT VALUE checkpoint FROM {};",
                record(RUN_TABLE, conversation)
            ))
            .await?;
        let messages = self
            .query(&format!(
                "SELECT VALUE messages FROM {};",
                record(CONVERSATION_TABLE, conversation)
            ))
            .await?;

        let run = match run.get(0) {
            Some(Value::String(json)) => Some(Checkpoint::from_json(json)?),
            None | Some(Value::Null) => None,
            Some(other) => {
                return Err(Error::Store(format!(
                    "the stored run is not a checkpoint string: {other}"
                )));
            }
        };
        let messages = match messages.get(0) {
            Some(Value::Array(_)) => serde_json::from_value(messages[0].clone())?,
            None | Some(Value::Null) => Vec::<Message>::new(),
            Some(other) => {
                return Err(Error::Store(format!(
                    "the stored conversation is not an array: {other}"
                )));
            }
        };
        // The pair store keeps no summaries: it is the older shape, and the bot's
        // turns run on the typed store that does. A load here reports none, and
        // `record_summary` keeps the trait default refusal.
        Ok(Stored {
            run,
            messages,
            summary: None,
        })
    }

    async fn save(&self, conversation: &str, state: TurnState<'_>) -> Result<()> {
        let run = match state.run {
            Some(checkpoint) => format!(
                "UPSERT {} SET checkpoint = {}, updated_at = time::now();",
                record(RUN_TABLE, conversation),
                literal(&Value::String(checkpoint.to_json()?)),
            ),
            // The end of a turn: the run is gone and its messages are kept, and these two
            // must not come apart.
            None => format!("DELETE {};", record(RUN_TABLE, conversation)),
        };
        let messages = format!(
            "UPSERT {} SET messages = {}, updated_at = time::now();",
            record(CONVERSATION_TABLE, conversation),
            literal(&serde_json::to_value(state.messages)?),
        );
        // TODO(transact): one transaction for run + messages.
        //
        // A multi-statement body is *not* one: the server answers each statement and keeps
        // the ones that succeeded (checked against 4.x over `/sql`: with the second
        // statement failing, the first one's row is there afterwards). Only an explicit
        // `BEGIN TRANSACTION; …; COMMIT TRANSACTION;` at the start of the body is atomic,
        // and a `THROW` anywhere inside aborts the whole of it — but an aborted explicit
        // transaction reports `Cannot COMMIT: the transaction was aborted due to a prior
        // error`, and the HTTP endpoint gives no way to tell that apart from a plain
        // failure, nor a session to retry on. `TypedRunStore` does not use this pair: its
        // save goes through `transaction::transaction`, which reports the cause of an abort.
        // This store keeps only `place`, and here the writes are ordered run-then-messages,
        // so a failure in between leaves the run in flight and the turn replayable rather
        // than lost.
        self.query(&format!("{run}\n{messages}")).await?;
        Ok(())
    }
}

impl SurrealRunStore {
    /// One request to `/sql`: `query`, with `vars` as `$variables` (each value JSON text, which
    /// the server parses, so a string stays a string), waiting at most `wait`. Every
    /// statement's answer comes back, the failed ones too; only a request that got no
    /// statement list at all is an error.
    ///
    /// Traced as `surrealdb.sql` at debug: the query's opening (vectors and long text cut),
    /// how many statements answered and how many failed, and each failure's reason.
    #[tracing::instrument(
        name = "surrealdb.sql",
        level = "debug",
        skip_all,
        fields(
            db.namespace = %self.config.namespace,
            db.name = %self.config.database,
            db.query.text = %summary(query),
            db.statements = tracing::field::Empty,
            db.failed = tracing::field::Empty,
        )
    )]
    pub(crate) async fn request(
        &self,
        query: &str,
        vars: &[(String, String)],
        wait: Option<std::time::Duration>,
    ) -> Result<Vec<StatementResult>> {
        let url = format!("{}/sql", self.config.http_url());
        let mut request = self
            .client
            .post(url)
            .query(vars)
            .header("surreal-ns", &self.config.namespace)
            .header("surreal-db", &self.config.database)
            .header("authorization", self.config.auth.header())
            .header("accept", "application/json")
            .header("content-type", "text/plain")
            .body(query.to_string());
        request = request.timeout(wait.unwrap_or(DEFAULT_WAIT));
        let response = request.send().await.map_err(|error| {
            if error.is_timeout() {
                Error::Store("the database did not answer in time".to_string())
            } else {
                Error::Store(format!("the query could not be sent: {error}"))
            }
        })?;

        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| Error::Store(format!("the answer could not be read: {error}")))?;
        if !status.is_success() {
            return Err(Error::Store(format!(
                "SurrealDB answered {status}: {}",
                body.trim()
            )));
        }
        let answers: Vec<StatementResult> = serde_json::from_str(&body).map_err(|error| {
            Error::Store(format!("the answer is not a statement list: {error}"))
        })?;
        let span = tracing::Span::current();
        span.record("db.statements", answers.len());
        let mut failed = 0;
        for (index, answer) in answers.iter().enumerate() {
            if !answer.ok() {
                failed += 1;
                tracing::debug!(statement = index + 1, why = %answer.result, "a statement failed");
            }
        }
        span.record("db.failed", failed);
        Ok(answers)
    }
}

/// The opening of `query` for a trace: one line, at most 300 characters, so a batch of
/// vectors or a long text does not drown the log.
fn summary(query: &str) -> String {
    let line: String = query.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= 300 {
        return line;
    }
    let mut cut: String = line.chars().take(299).collect();
    cut.push('…');
    cut
}

/// One statement's answer from `/sql`.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct StatementResult {
    /// `OK` or `ERR`.
    pub status: String,
    /// What it returned, or why it failed.
    #[serde(default)]
    pub result: Value,
}

impl StatementResult {
    /// Whether the statement succeeded.
    pub fn ok(&self) -> bool {
        self.status == "OK"
    }
}

/// A record id as SurrealQL: `type::record("table", "id")`, both parts quoted as JSON
/// strings (which SurrealQL reads the same way).
fn record(table: &str, id: &str) -> String {
    format!(
        "type::record({}, {})",
        literal(&Value::String(table.to_string())),
        literal(&Value::String(id.to_string()))
    )
}

/// A value as a SurrealQL literal. JSON is a subset of what SurrealDB parses, so the
/// serialized form is used rather than anything hand-escaped.
fn literal(value: &Value) -> String {
    value.to_string()
}

/// Base64 for a Basic credential: no dependency for eight lines of arithmetic.
fn base64(text: &str) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_of_as_known_string() {
        assert_eq!(base64("user:pass"), "dXNlcjpwYXNz");
        assert_eq!(base64("a"), "YQ==");
        assert_eq!(base64("ab"), "YWI=");
        assert_eq!(base64("abc"), "YWJj");
    }

    #[test]
    fn a_secret_is_read_as_the_auth_it_is() {
        assert!(matches!(
            Auth::from_secret("kaguya:hunter2"),
            Auth::Basic { .. }
        ));
        assert!(matches!(
            Auth::from_secret("dXNlcjpwYXNz"),
            Auth::BasicBase64(_)
        ));
        assert!(matches!(
            Auth::from_secret("Bearer abc.def"),
            Auth::Bearer(_)
        ));
        assert_eq!(
            Auth::from_secret("kaguya:hunter2").header(),
            "Basic a2FndXlhOmh1bnRlcjI="
        );
    }

    #[test]
    fn a_ws_url_derives_the_pair_stores_http_base() {
        let base = |url: &str| {
            SurrealConfig {
                url: url.to_string(),
                namespace: String::new(),
                database: String::new(),
                auth: Auth::BasicBase64(String::new()),
            }
            .http_url()
        };
        assert_eq!(base("ws://127.0.0.1:8000"), "http://127.0.0.1:8000");
        assert_eq!(base("ws://127.0.0.1:8000/rpc"), "http://127.0.0.1:8000");
        assert_eq!(base("wss://db.example/"), "https://db.example");
        assert_eq!(base("http://127.0.0.1:8000"), "http://127.0.0.1:8000");
        assert_eq!(base("https://db.example/"), "https://db.example");
    }

    #[test]
    fn an_id_is_quoted_so_it_cannot_end_the_query() {
        assert_eq!(
            record(RUN_TABLE, "a\"b; DELETE tsukuyomi_run"),
            "type::record(\"tsukuyomi_run\", \"a\\\"b; DELETE tsukuyomi_run\")"
        );
    }
}
