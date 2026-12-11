//! A transaction that is one request.
//!
//! The SDK's `Surreal::begin` keeps a transaction open across calls, which needs a session the
//! server holds; over HTTP there is none, and `begin` fails with "Method not found". SurrealQL
//! has its own `BEGIN … COMMIT`, which the server runs as one unit wherever the statements came
//! from. So a transaction here is built first and sent once:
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
pub struct Committed(IndexedResults);

impl Committed {
    /// The result of the statement at `slot`.
    pub fn take<R>(&mut self, slot: Slot) -> Result<R>
    where
        R: SurrealValue,
        usize: QueryResult<R>,
    {
        self.0
            .take(slot.0)
            .map_err(|error| Error::Store(format!("reading statement {}: {error}", slot.0)))
    }
}

/// Build a transaction with `build`, send it as one request, and hand back its results — or the
/// reason it was not committed, in which case nothing it held was written.
///
/// `build` returns whatever it needs to carry out, typically the [`Slot`]s to read.
pub async fn transaction<C, T, F>(db: &Surreal<C>, build: F) -> Result<(Committed, T)>
where
    C: Connection,
    F: FnOnce(&mut Transaction) -> Result<T>,
{
    let mut tx = Transaction::default();
    let carried = build(&mut tx)?;
    let mut response = db
        .query(tx.script())
        .bind(tx.vars)
        .await
        .map_err(|error| Error::Store(format!("sending the transaction: {error}")))?;
    let mut errors: Vec<_> = response.take_errors().into_iter().collect();
    if errors.is_empty() {
        return Ok((Committed(response), carried));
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

    #[test]
    fn the_failure_named_is_the_cause_not_its_consequences() {
        assert!(is_consequence("The query was not executed due to a failed transaction"));
        assert!(is_consequence("Cannot COMMIT: the transaction was aborted due to a prior error"));
        assert!(!is_consequence("An error occurred: the conversation changed"));
    }
}
