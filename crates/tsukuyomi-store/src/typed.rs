//! The typed door onto the schema: create a row, read it back, relate two of them.
//!
//! Deliberately thin. It is not an ORM and it does not own the shapes — [`crate::model`] does,
//! and the DDL does. What it owns is the three calls the shapes are used through, so that the
//! places that write a conversation or a step do not each spell out the table name and the
//! error handling.
//!
//! Why this exists next to the older [`crate::SurrealRunStore`], which talks to `/sql` over
//! reqwest: that store is the *pair* store (one checkpoint and one message list per
//! conversation, in two tables this schema does not define), and it is being replaced by a
//! store over `conversation`/`run`/`entry`. There is no shape written by both — the reason to
//! say so out loud is that two writers for one table would be two sources of truth, and this
//! is the one that knows [`crate::model`].
//!
//! Auth reality (the 2026-12-14 incident, token expiry at ~1h broke prod turns): a root
//! `signin` against a 4.x server returns a JWT access token with a one-hour TTL — measured
//! off the wire (`exp - iat = 3600`) — and the SDK's HTTP engine then sends it as
//! `Authorization: Bearer` on every request. There is no public SDK path to per-request
//! Basic for RPC sessions: every signin variant comes back as a token, `Config::user` is
//! only consulted by the local engines, and a URL-userinfo Basic header is sent but the
//! server still runs the RPC session as anonymous (a principal binds only on
//! signin/authenticate). So [`connect`] re-signs-in on a background timer comfortably
//! inside the TTL; see [`REFRESH_INTERVAL`]. (A WebSocket transport fares better natively:
//! the SDK's WS engine keeps a refresh token, retries `authenticate` with it on expiry,
//! and replays setup on reconnect — the loop here is the HTTP fix and a harmless belt
//! there.) The older pair store needs none of this: it sends its Basic header fresh on
//! every `/sql` request.

use surrealdb::types::{RecordId, SurrealValue, Value};
use surrealdb::{Connection, Surreal};
use tsukuyomi_core::{Error, Result};

/// A [`Surreal`] client with the schema's shapes in front of it.
#[derive(Debug, Clone)]
pub struct TypedStore<C: Connection> {
    db: Surreal<C>,
}

impl<C: Connection> TypedStore<C> {
    /// A store over an open client. The namespace and database are the client's business.
    pub fn new(db: Surreal<C>) -> Self {
        Self { db }
    }

    /// The client, for the queries that are not one of these three.
    pub fn client(&self) -> &Surreal<C> {
        &self.db
    }

    /// Create a row and return it as the database stored it.
    ///
    /// A row whose `id` is `None` gets one from the server; one with an id keeps it. The
    /// answer is what was written back, so a caller sees the defaults and the computed columns
    /// (`run.open`, `embedding.kind`) rather than guessing at them.
    pub async fn create<T: SurrealValue>(&self, table: &str, row: T) -> Result<T> {
        let created: Option<T> = self
            .db
            .create(table)
            .content(row)
            .await
            .map_err(|error| Error::Store(format!("creating a {table}: {error}")))?;
        created.ok_or_else(|| Error::Store(format!("creating a {table} returned no row")))
    }

    /// Insert a row into `table` and return it as stored. The SDK spells a
    /// single-row insert as a create with content; a row whose `id` is
    /// `None` gets one from the server, as in [`create`](Self::create).
    pub async fn insert<T: SurrealValue>(&self, table: &str, row: T) -> Result<T> {
        // The SDK answers a table insert with the rows as a vec (a
        // single-row content is a one-element vec), where `create` answers
        // an option; the written row is the vec's first, as `create`'s was.
        let made: Vec<T> = self
            .db
            .insert(table)
            .content(row)
            .await
            .map_err(|error| Error::Store(format!("inserting into {table}: {error}")))?;
        made.into_iter()
            .next()
            .ok_or_else(|| Error::Store(format!("inserting into {table} returned no row")))
    }

    /// Replace the row at `id` with `row`, creating it when there is no such
    /// row, and return it as stored. Content replaces the whole document:
    /// a field `row` leaves `None` is cleared, so a partial write belongs
    /// in [`merge`](Self::merge) or [`upsert_merge`](Self::upsert_merge).
    pub async fn upsert<T: SurrealValue>(&self, id: RecordId, row: T) -> Result<T> {
        let table = id.table.to_string();
        let made: Option<T> = self
            .db
            .upsert(id)
            .content(row)
            .await
            .map_err(|error| Error::Store(format!("upserting into {table}: {error}")))?;
        made.ok_or_else(|| Error::Store(format!("upserting into {table} returned no row")))
    }

    /// Replace the row at `id` with `row` and return it as stored. Unlike
    /// [`upsert`](Self::upsert) a missing row is not created.
    pub async fn update<T: SurrealValue>(&self, id: RecordId, row: T) -> Result<T> {
        let table = id.table.to_string();
        let made: Option<T> = self
            .db
            .update(id)
            .content(row)
            .await
            .map_err(|error| Error::Store(format!("updating {table}: {error}")))?;
        made.ok_or_else(|| Error::Store(format!("updating {table} returned no row")))
    }

    /// Merge `patch`'s fields into the row at `id`, leaving its other
    /// fields alone, and return the row as stored.
    pub async fn merge<T: SurrealValue, D: SurrealValue>(
        &self,
        id: RecordId,
        patch: D,
    ) -> Result<T> {
        let table = id.table.to_string();
        let made: Option<T> = self
            .db
            .update(id)
            .merge(patch)
            .await
            .map_err(|error| Error::Store(format!("merging into {table}: {error}")))?;
        made.ok_or_else(|| Error::Store(format!("merging into {table} returned no row")))
    }

    /// Merge `patch`'s fields into the row at `id`, creating the row from
    /// the patch alone when there is no such row, and return it as stored.
    pub async fn upsert_merge<T: SurrealValue, D: SurrealValue>(
        &self,
        id: RecordId,
        patch: D,
    ) -> Result<T> {
        let table = id.table.to_string();
        let made: Option<T> = self
            .db
            .upsert(id)
            .merge(patch)
            .await
            .map_err(|error| Error::Store(format!("upserting into {table}: {error}")))?;
        made.ok_or_else(|| Error::Store(format!("upserting into {table} returned no row")))
    }

    /// Delete the row at `id`, returning it as it was (`RETURN BEFORE`,
    /// which the SDK's delete has built in), or `None` when there was no
    /// such row.
    pub async fn delete<T: SurrealValue>(&self, id: RecordId) -> Result<Option<T>> {
        let table = id.table.to_string();
        self.db
            .delete(id)
            .await
            .map_err(|error| Error::Store(format!("deleting from {table}: {error}")))
    }

    /// Read one row by record id: `None` when there is no such row.
    pub async fn select<T: SurrealValue>(&self, id: RecordId) -> Result<Option<T>> {
        self.db
            .select(id)
            .await
            .map_err(|error| Error::Store(format!("reading one row: {error}")))
    }

    /// Read every row of a table.
    pub async fn all<T: SurrealValue>(&self, table: &str) -> Result<Vec<T>> {
        self.db
            .select(table)
            .await
            .map_err(|error| Error::Store(format!("reading {table}: {error}")))
    }

    /// Create an edge row: `from -> edge -> to`, with `row` as the edge's own fields,
    /// and return the edge as stored.
    ///
    /// Through the SDK's relation insert (`INSERT RELATION`) rather than a hand-written
    /// `RELATE … RETURN AFTER`: for a table resource the SDK omits the `RETURN AFTER`
    /// clause, but an insert's default return is the rows after the write, so the answer
    /// is the created edge either way (the gated roundtrip exercises exactly this).
    /// The endpoints are the call's `from`/`to`, written over whatever `row` carried in
    /// its `in`/`out` fields — the same precedence the `RELATE` statement had, where the
    /// endpoints in the statement win over the content's.
    pub async fn relate<T: SurrealValue>(
        &self,
        edge: &str,
        from: RecordId,
        to: RecordId,
        row: T,
    ) -> Result<T> {
        let mut data = row.into_value();
        match &mut data {
            Value::Object(object) => {
                object.insert("in", from);
                object.insert("out", to);
            }
            _ => {
                return Err(Error::Store(format!(
                    "relating through {edge}: the edge row is not an object"
                )))
            }
        }
        let made: Vec<T> = self
            .db
            .insert(edge)
            .relation(data)
            .await
            .map_err(|error| Error::Store(format!("relating through {edge}: {error}")))?;
        made.into_iter()
            .next()
            .ok_or_else(|| Error::Store(format!("relating through {edge} returned no row")))
    }
}

// ---------------------------------------------------------------- connecting

use surrealdb::engine::any::Any;
use surrealdb::opt::auth::Root;

use crate::Auth;

/// A user and a password, out of whichever form the credential arrived in.
#[derive(Debug, Clone)]
pub struct Credentials {
    /// The user, such as `root`.
    pub user: String,
    /// The password.
    pub password: String,
}

impl Credentials {
    /// Read a credential the way the fleet stores it: `user:password`, a `Basic` header's
    /// base64, or — refused, with a reason — a bearer token, which is not a root sign-in.
    pub fn from_auth(auth: &Auth) -> Result<Self> {
        let split = |text: &str| -> Result<Self> {
            match text.split_once(':') {
                Some((user, password)) => Ok(Self {
                    user: user.to_string(),
                    password: password.to_string(),
                }),
                None => Err(Error::Store(
                    "the credential has no `:`; a root sign-in needs `user:password`".to_string(),
                )),
            }
        };
        match auth {
            Auth::Basic { user, password } => Ok(Self {
                user: user.clone(),
                password: password.clone(),
            }),
            Auth::BasicBase64(encoded) => {
                let bytes = decode_base64(encoded).ok_or_else(|| {
                    Error::Store("the credential is not base64 of `user:password`".to_string())
                })?;
                let text = String::from_utf8(bytes).map_err(|_| {
                    Error::Store("the decoded credential is not UTF-8".to_string())
                })?;
                split(&text)
            }
            Auth::Bearer(_) => Err(Error::Store(
                "this is a bearer token, not a root sign-in; a token signs in with \
                 `signin`, which the typed store does not take yet"
                    .to_string(),
            )),
        }
    }
}

/// Open a client to the server `config` names and sign in as root.
///
/// The one place the crate knows how a connection is made, so the schema and the typed store
/// cannot disagree about the namespace, the database or the credential. It is the SDK's
/// `any` engine, which picks the protocol from the URL's scheme: the same client type the
/// schema tools take, so a caller holds one connection rather than two.
///
/// The sign-in token expires after about an hour (see the module docs), so for a remote
/// endpoint this also starts a background loop that re-signs-in every
/// [`REFRESH_INTERVAL`] — inside `connect` itself, through the same `Surreal<Any>` client
/// whatever transport the URL selects, so no caller has to remember a timer of its own and
/// a future transport switch inherits it. Clones of the client share the session, so the
/// one loop covers every holder. Local engines (`memory`, `surrealkv:`) have no expiring
/// token and start no loop. On a WebSocket transport the SDK additionally holds a refresh
/// token and retries `authenticate` with it when an access token expires (and replays
/// setup incl. signin on reconnect), so the 1h access token is not a hard wall there the
/// way the HTTP engine's per-request Bearer is — this loop remains the fix for HTTP and a
/// harmless belt on WS.
pub async fn connect(config: &crate::SurrealConfig) -> Result<Surreal<Any>> {
    // This crate's tree compiles both rustls providers — reqwest's, for the `/sql` path, and
    // the SDK's, for this one — and rustls refuses to pick between them, panicking on the
    // first TLS handshake. Choosing one here (unless the binary already chose) is what keeps
    // `connect` a single call rather than a rule every caller has to know.
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let credentials = Credentials::from_auth(&config.auth)?;
    // The SDK's socket refuses one message past 64 MiB, and the busiest
    // conversation already serialises its whole transcript past that on every
    // load — the server answers, the client drops the frame, and the read
    // surfaces as `Connection reset`. A higher ceiling costs nothing until a
    // message is that big.
    let options = surrealdb::opt::Config::new()
        .websocket(surrealdb::opt::WebsocketConfig::new().max_message_size(MAX_MESSAGE_SIZE))
        .map_err(|error| Error::Store(format!("configuring the socket: {error}")))?;
    let db = surrealdb::engine::any::connect((config.url.as_str(), options))
        .await
        .map_err(|error| Error::Store(format!("connecting to {}: {error}", config.url)))?;
    db.signin(Root {
        username: credentials.user,
        password: credentials.password,
    })
    .await
    .map_err(|error| Error::Store(format!("signing in as root: {error}")))?;
    db.use_ns(&config.namespace)
        .use_db(&config.database)
        .await
        .map_err(|error| {
            Error::Store(format!(
                "selecting {}/{}: {error}",
                config.namespace, config.database
            ))
        })?;
    if refresh_loop_needed(&config.url) {
        spawn_refresh_loop(db.clone(), config.clone());
    }
    Ok(db)
}

/// How often a connected client re-signs-in before its token ages out.
///
/// The access token's TTL is 3600s (measured from a live sign-in's JWT claims) and there
/// is no server flag to extend it, so the loop runs four times per TTL at fifteen minutes:
/// even three consecutive failed refreshes still land the next attempt inside the hour.
/// This is the regression pin for the 2026-12-14 incident, where nothing re-signed-in and
/// every store call failed 401 from ~63 minutes after process start until restart.
pub const REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(900);

/// The largest single WebSocket message this client will read: the SDK's 64 MiB
/// default is under one conversation's serialised transcript, and the drop it
/// causes arrives as a reset on whichever read was in flight.
const MAX_MESSAGE_SIZE: usize = 256 << 20;

/// The TTL a root sign-in token is issued with, as measured off the wire. Kept beside
/// [`REFRESH_INTERVAL`] so the test that pins one against the other names the incident's
/// number rather than a bare constant.
const ACCESS_TOKEN_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

/// Whether an endpoint's client holds an expiring token worth a refresh loop: everything
/// remote does, the embedded engines do not.
fn refresh_loop_needed(url: &str) -> bool {
    !matches!(
        url.split(':').next().unwrap_or(url),
        "memory" | "surrealkv" | "rocksdb" | "indxdb" | "tikv"
    )
}

/// How long until the next refresh is due, given how long ago the last sign-in was: zero
/// once the interval has passed, never negative.
fn until_next_refresh(elapsed: std::time::Duration) -> std::time::Duration {
    REFRESH_INTERVAL.checked_sub(elapsed).unwrap_or_default()
}

/// Re-sign-in on `db` every [`REFRESH_INTERVAL`], logging each failure and retrying on the
/// next tick. Detached: it lives as long as the process does, which for a client handed
/// out by [`connect`] is the point. The first tick is skipped — `connect` has just signed
/// in. Transport-agnostic by construction: it only calls [`refresh`] on the client
/// `connect` built, so an `any`-engine transport switch (HTTP today, WebSockets in
/// another fork) keeps the loop unchanged.
fn spawn_refresh_loop(db: Surreal<Any>, config: crate::SurrealConfig) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(REFRESH_INTERVAL);
        tick.tick().await;
        loop {
            tick.tick().await;
            if let Err(error) = refresh(&db, &config).await {
                tracing::warn!(%error, "re-signing-in to the store failed; retrying next tick");
            }
        }
    });
}

/// Sign `db` in again as root, replacing its session token.
///
/// The token `connect` signs in with expires after about an hour, and a long-lived
/// process whose token ages out sees every store call fail 401 (`reading traces: ... 401
/// Unauthorized` was one symptom; the 2026-12-14 incident was every SDK store call failing
/// from ~63 minutes after start until restart). [`connect`] runs this on
/// [`REFRESH_INTERVAL`] for remote endpoints (see [`spawn_refresh_loop`]); clones of the
/// client share the session, so one refresh covers every holder. Exported for callers who
/// build their own client and want the same re-sign-in by hand.
pub async fn refresh(db: &Surreal<Any>, config: &crate::SurrealConfig) -> Result<()> {
    let credentials = Credentials::from_auth(&config.auth)?;
    db.signin(Root {
        username: credentials.user,
        password: credentials.password,
    })
    .await
    .map_err(|error| Error::Store(format!("re-signing in as root: {error}")))?;
    Ok(())
}

/// Base64, decoding this time: the fleet's credential is a `Basic` value, and the crate
/// already encodes one by hand rather than take a dependency for eight lines.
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
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let mut accumulator = 0u32;
    let mut bits = 0u32;
    for byte in text.trim().bytes() {
        if byte == b'=' {
            break;
        }
        if byte.is_ascii_whitespace() {
            continue;
        }
        accumulator = (accumulator << 6) | alphabet(byte)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((accumulator >> bits) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_basic_credential_is_read_back() {
        // "root:hunter2"
        let auth = Auth::BasicBase64("cm9vdDpodW50ZXIy".to_string());
        let credentials = Credentials::from_auth(&auth).unwrap();
        assert_eq!(credentials.user, "root");
        assert_eq!(credentials.password, "hunter2");
    }

    #[test]
    fn the_refresh_loop_beats_the_token_ttl() {
        // The 2026-12-14 incident in one assertion: nothing re-signed-in, so the one-hour
        // token became a permanent 401 at ~63 minutes. The loop must land several times
        // per TTL, so a few failed ticks cannot age the token out.
        assert!(
            REFRESH_INTERVAL * 4 <= ACCESS_TOKEN_TTL,
            "refresh every {REFRESH_INTERVAL:?} against a {ACCESS_TOKEN_TTL:?} token"
        );
        assert_eq!(
            until_next_refresh(std::time::Duration::ZERO),
            REFRESH_INTERVAL
        );
        assert_eq!(
            until_next_refresh(REFRESH_INTERVAL),
            std::time::Duration::ZERO
        );
        assert_eq!(
            until_next_refresh(REFRESH_INTERVAL * 2),
            std::time::Duration::ZERO
        );
    }

    #[test]
    fn only_remote_endpoints_get_a_refresh_loop() {
        for url in [
            "http://127.0.0.1:8000",
            "https://surreal.example",
            "ws://127.0.0.1:8000",
            "127.0.0.1:8000",
        ] {
            assert!(refresh_loop_needed(url), "{url} holds an expiring token");
        }
        for url in ["memory", "surrealkv:/tmp/db"] {
            assert!(!refresh_loop_needed(url), "{url} has no token to age out");
        }
    }

    #[test]
    fn a_secret_with_no_pair_is_refused_rather_than_guessed() {
        assert!(Credentials::from_auth(&Auth::BasicBase64("cm9vdA==".to_string())).is_err());
        assert!(Credentials::from_auth(&Auth::Bearer("t".to_string())).is_err());
    }
}
