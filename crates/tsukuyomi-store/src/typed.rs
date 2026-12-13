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

use surrealdb::types::{RecordId, SurrealValue};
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

    /// Create an edge row: `from -> edge -> to`, with `row` as the edge's own fields.
    ///
    /// `edge` is a type's own `TABLE`, never anything a message supplied, so it is written
    /// into the statement; the two record ids and the payload are bound.
    pub async fn relate<T: SurrealValue>(
        &self,
        edge: &str,
        from: RecordId,
        to: RecordId,
        row: T,
    ) -> Result<T> {
        let statement = format!("RELATE $from->{edge}->$to CONTENT $row RETURN AFTER");
        let mut response = self
            .db
            .query(statement)
            .bind(("from", from))
            .bind(("to", to))
            .bind(("row", row))
            .await
            .map_err(|error| Error::Store(format!("relating through {edge}: {error}")))?;
        let made: Vec<T> = response
            .take(0)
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
pub async fn connect(config: &crate::SurrealConfig) -> Result<Surreal<Any>> {
    // This crate's tree compiles both rustls providers — reqwest's, for the `/sql` path, and
    // the SDK's, for this one — and rustls refuses to pick between them, panicking on the
    // first TLS handshake. Choosing one here (unless the binary already chose) is what keeps
    // `connect` a single call rather than a rule every caller has to know.
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let credentials = Credentials::from_auth(&config.auth)?;
    let db = surrealdb::engine::any::connect(config.url.as_str())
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
    Ok(db)
}

/// Sign `db` in again as root, replacing its session token.
///
/// The token `connect` signs in with expires, and nothing else
/// re-signs-in: a long-lived bot's store calls eventually fail 401
/// on every read and write (`reading traces: ... 401 Unauthorized`
/// was the symptom, hours after a healthy start). The bot runs
/// this on a timer (see `bot::run`); clones of the client share
/// the session, so one refresh covers every holder. Short-lived
/// callers (schema tools, tests) never need it.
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
    fn a_secret_with_no_pair_is_refused_rather_than_guessed() {
        assert!(Credentials::from_auth(&Auth::BasicBase64("cm9vdA==".to_string())).is_err());
        assert!(Credentials::from_auth(&Auth::Bearer("t".to_string())).is_err());
    }
}
