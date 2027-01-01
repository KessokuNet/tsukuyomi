//! A transaction built first, then run as one unit.
//!
//! The builder below ([`Transaction`]: `bind`/`ensure`/`run` -> [`Slot`]) is the public
//! shape callers write against, and it has not changed; what executes it has. Over
//! WebSocket (and the embedded engine) the SDK's interactive transaction is available —
//! `db.begin()`, statements on that handle, `commit()` — so [`transaction`] opens one,
//! runs every built statement on it, and commits; a failed [`ensure`](Transaction::ensure)
//! cancels it, and nothing it wrote survives. Over HTTP there is still no server session
//! (`begin` fails with "Method not found"), so there the same built statements fall
//! back to SurrealQL's own `BEGIN … COMMIT`, sent as one batch — which the server runs
//! as one unit wherever the statements came from. Either way the unit is atomic and the
//! [`Committed`] slots read the same. A transaction here is built first and sent once:
//!
//! ```ignore
//! let mut done = transaction(&db, |tx| {
//!     tx.bind("c", conversation.clone());
//!     tx.ensure("(SELECT VALUE entry_count FROM ONLY $c) = $stored", "the conversation changed");
//!     let count = tx.run("UPDATE $c SET entry_count += 1 RETURN VALUE entry_count");
//!     Ok(count)
//! })
//! .await?;
//! ```
//!
//! What cannot be read inside it is decided before it: read, decide in Rust, then write with
//! an [`ensure`](Transaction::ensure) that what was read is still so. That is compare-and-write,
//! the same contract rig-memory's stores keep, and it holds without a session: a guard that
//! fails throws, the throw aborts the transaction, and nothing in it is written.

use surrealdb::opt::QueryResult;
use surrealdb::types::{Object, SurrealValue};
use surrealdb::{Connection, IndexedResults, Surreal};
use tsukuyomi_core::{Error, Result};

/// The statements and bindings of one transaction, while it is built.
#[derive(Debug, Default)]
pub struct Transaction {
    statements: Vec<String>,
    vars: Object,
    guards: usize,
}

/// Where a statement's result is in the response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot(usize);

impl Transaction {
    /// Add a statement; its result is read from the committed transaction at the returned slot.
    pub fn run(&mut self, statement: impl Into<String>) -> Slot {
        self.statements.push(statement.into());
        // `BEGIN` is the response's first result, so the statements start at one.
        Slot(self.statements.len())
    }

    /// Bind `$name` for every statement of the transaction.
    pub fn bind(&mut self, name: &str, value: impl SurrealValue) -> &mut Self {
        self.vars.insert(name, value);
        self
    }

    /// Abort the whole transaction, writing nothing, unless `condition` holds when it runs.
    /// `refusal` is the error the caller gets.
    pub fn ensure(&mut self, condition: &str, refusal: &str) -> &mut Self {
        let name = format!("refusal_{}", self.guards);
        self.guards += 1;
        self.vars.insert(name.as_str(), refusal.to_string());
        self.statements
            .push(format!("IF !({condition}) {{ THROW ${name} }}"));
        self
    }

    fn script(&self) -> String {
        let mut script = String::from("BEGIN TRANSACTION;\n");
        for statement in &self.statements {
            script.push_str(statement.trim_end().trim_end_matches(';'));
            script.push_str(";\n");
        }
        script.push_str("COMMIT TRANSACTION;");
        script
    }
}

/// A committed transaction's results.
#[derive(Debug)]
pub enum Committed {
    /// The `BEGIN … COMMIT` batch's one response: `BEGIN` is result 0, so a
    /// statement's slot is its index in the response, as [`Slot`] numbers it.
    Batch(IndexedResults),
    /// One response per built statement, in build order: a statement's slot
    /// is its position here plus one.
    Interactive(Vec<IndexedResults>),
}

impl Committed {
    /// The result of the statement at `slot`.
    pub fn take<R>(&mut self, slot: Slot) -> Result<R>
    where
        R: SurrealValue,
        usize: QueryResult<R>,
    {
        match self {
            Committed::Batch(results) => results.take(slot.0).map_err(|error| {
                Error::Store(format!("reading statement {}: {error}", slot.0))
            }),
            Committed::Interactive(responses) => responses
                .get_mut(slot.0 - 1)
                .ok_or_else(|| Error::Store(format!("reading statement {}: no such statement", slot.0)))?
                .take(0)
                .map_err(|error| Error::Store(format!("reading statement {}: {error}", slot.0))),
        }
    }
}

/// Build a transaction with `build`, run it as one unit, and hand back its results — or the
/// reason it was not committed, in which case nothing it held was written.
///
/// `build` returns whatever it needs to carry out, typically the [`Slot`]s to read.
///
/// The run is interactive where the engine has a session — `db.begin()`, every statement
/// on that handle, `commit()`, and `cancel()` on the first failure, so a failed
/// [`ensure`](Transaction::ensure) surfaces its own refusal text and writes nothing.
/// Where `begin` is refused (the HTTP engine, which has no session), the built statements
/// go out as one `BEGIN … COMMIT` batch instead, with the refusal recovered from the
/// batch's errors as before. Callers see one API either way.
pub async fn transaction<C, T, F>(db: &Surreal<C>, build: F) -> Result<(Committed, T)>
where
    C: Connection,
    F: FnOnce(&mut Transaction) -> Result<T>,
{
    let mut tx = Transaction::default();
    let carried = build(&mut tx)?;
    // `begin` takes the client by value; a clone shares its session, and
    // the transaction handle carries that session for its statements.
    match db.clone().begin().await {
        Ok(open) => interactive(open, &tx, carried).await,
        Err(_) => batch(db, &tx, carried).await,
    }
}

/// The interactive run: every built statement on the open transaction, then commit.
/// The first statement that fails — a thrown [`ensure`](Transaction::ensure) guard, a
/// refused write — cancels the whole transaction, and its error is the refusal the
/// caller gets.
async fn interactive<C, T>(
    open: surrealdb::method::Transaction<C>,
    tx: &Transaction,
    carried: T,
) -> Result<(Committed, T)>
where
    C: Connection,
{
    let mut responses = Vec::with_capacity(tx.statements.len());
    for statement in &tx.statements {
        let query = statement.trim_end().trim_end_matches(';');
        let outcome = open
            .query(query)
            .bind(tx.vars.clone())
            .await
            .and_then(|response| response.check());
        match outcome {
            Ok(response) => responses.push(response),
            Err(error) => {
                let _ = open.cancel().await;
                return Err(Error::Store(error.to_string()));
            }
        }
    }
    match open.commit().await {
        Ok(_) => Ok((Committed::Interactive(responses), carried)),
        Err(error) => Err(Error::Store(error.to_string())),
    }
}

/// The batch run, for an engine with no session: the built statements wrapped in
/// SurrealQL's own `BEGIN … COMMIT`, sent once.
async fn batch<C, T>(db: &Surreal<C>, tx: &Transaction, carried: T) -> Result<(Committed, T)>
where
    C: Connection,
{
    let mut response = db
        .query(tx.script())
        .bind(tx.vars.clone())
        .await
        .map_err(|error| Error::Store(format!("sending the transaction: {error}")))?;
    let mut errors: Vec<_> = response.take_errors().into_iter().collect();
    if errors.is_empty() {
        return Ok((Committed::Batch(response), carried));
    }
    // When one statement fails, every other one reports that it was not executed. The one
    // that says why is the one that is not such a report.
    errors.sort_by_key(|(index, _)| *index);
    let cause = errors
        .iter()
        .map(|(_, error)| error.to_string())
        .find(|message| !is_consequence(message))
        .unwrap_or_else(|| errors[0].1.to_string());
    Err(Error::Store(cause))
}

fn is_consequence(message: &str) -> bool {
    message.contains("not executed due to")
        || message.contains("Cannot COMMIT")
        || message.contains("transaction was aborted")
}

/// Whether a store error names the transport dying under the client — a reset
/// socket, a closed connection, a broken pipe — rather than the database
/// refusing the work. A read that hit one of these has not been answered at
/// all, so running it again is safe; a refusal is not, and is never retried.
pub fn is_transport(error: &Error) -> bool {
    let Error::Store(message) = error else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    [
        "connection reset",
        "broken pipe",
        "connection closed",
        "unexpected eof",
        "not connected",
        "connection error",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

/// How many times [`retrying`] runs a read again before giving up.
const TRANSPORT_RETRIES: u32 = 2;

/// Run a read again when the transport died under it.
///
/// The WebSocket session is one socket for every store operation, and the
/// server closing it (a reset, an idle cull, a restart) surfaces as an error on
/// the statement that happened to be in flight. The client's router reconnects
/// on the next attempt, so one retry usually suffices; the caller passes work
/// that may be repeated — reads, never writes.
pub async fn retrying<T, F, Fut>(mut once: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut retries = 0;
    loop {
        match once().await {
            Err(error) if retries < TRANSPORT_RETRIES && is_transport(&error) => {
                retries += 1;
                tracing::warn!(
                    error = %error,
                    attempt = retries,
                    "the socket died under a read; running it again"
                );
                tokio::time::sleep(std::time::Duration::from_millis(200 * retries as u64)).await;
            }
            outcome => return outcome,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements_are_wrapped_and_numbered_after_begin() {
        let mut tx = Transaction::default();
        let first = tx.run("SELECT 1;");
        tx.ensure("$a = 1", "no");
        let third = tx.run("RETURN 3");
        assert_eq!(first, Slot(1));
        assert_eq!(third, Slot(3));
        assert_eq!(
            tx.script(),
            "BEGIN TRANSACTION;\nSELECT 1;\nIF !($a = 1) { THROW $refusal_0 };\nRETURN 3;\nCOMMIT TRANSACTION;"
        );
    }

    /// Over a local (embedded) engine, which has a session like the WebSocket one: a
    /// failed ensure writes nothing and names its refusal, and the same transaction
    /// with the guard holding commits and its slots read back. This is the
    /// compare-and-write contract the run store's saves stand on — a silent partial
    /// write here is a rewritten transcript there.
    #[tokio::test]
    async fn a_failed_ensure_rolls_everything_back() {
        use surrealdb::types::{RecordId, Value};

        let db = surrealdb::engine::any::connect("mem://")
            .await
            .expect("an in-memory engine");
        db.use_ns("t").use_db("t")
            .await
            .expect("namespace and database");
        // The table exists as the schema would make it, so reading a row
        // back is a `None`, not a missing-table error.
        db.query("DEFINE TABLE thing;")
            .await
            .expect("the table")
            .check()
            .expect("the table");
        let id = RecordId::new("thing", "one");

        let refused = transaction(&db, |tx| {
            tx.bind("id", id.clone());
            tx.ensure("false", "the conversation changed");
            tx.run("CREATE $id SET note = 'x'");
            Ok(())
        })
        .await;
        let error = refused.expect_err("a failed ensure refuses the transaction");
        assert!(
            error.to_string().contains("the conversation changed"),
            "the refusal names itself: {error}"
        );
        let kept: Option<Value> = db.select(id.clone()).await.expect("reading back");
        assert!(kept.is_none(), "nothing was written: {kept:?}");

        let (mut committed, made) = transaction(&db, |tx| {
            tx.bind("id", id.clone());
            tx.ensure("true", "the conversation changed");
            let slot = tx.run("CREATE $id SET note = 'x' RETURN VALUE id");
            Ok(slot)
        })
        .await
        .expect("the guarded transaction commits");
        let back: Option<RecordId> = committed.take(made).expect("the created id");
        assert_eq!(back.as_ref(), Some(&id));
        let kept: Option<Value> = db.select(id).await.expect("reading back");
        assert!(kept.is_some(), "the committed row is there");
    }

    #[test]
    fn the_failure_named_is_the_cause_not_its_consequences() {
        assert!(is_consequence("The query was not executed due to a failed transaction"));
        assert!(is_consequence("Cannot COMMIT: the transaction was aborted due to a prior error"));
        assert!(!is_consequence("An error occurred: the conversation changed"));
    }

    /// A socket that died under a read is worth another look; a refusal is the
    /// database's answer and stays one.
    #[tokio::test]
    async fn a_reset_is_read_again_and_a_refusal_is_not() {
        let mut calls = 0;
        let read = retrying(|| {
            calls += 1;
            let attempt = calls;
            async move {
                if attempt < 3 {
                    Err(Error::Store("Connection reset".into()))
                } else {
                    Ok(7)
                }
            }
        })
        .await;
        assert_eq!(read.expect("the third attempt answers"), 7);
        assert_eq!(calls, 3);

        let mut calls = 0;
        let refused: Result<i32> = retrying(|| {
            calls += 1;
            async move { Err(Error::Store("the conversation changed".into())) }
        })
        .await;
        assert!(refused.is_err());
        assert_eq!(calls, 1, "a refusal is not retried");
    }
}
