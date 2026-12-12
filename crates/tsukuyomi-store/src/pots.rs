//! What the legacy import kept that this runtime does not otherwise model.
//!
//! `pots_about` (0012) holds the source's edges, copied verbatim when the store was migrated. They
//! are provenance, not memory edges: this runtime's `about` is `IN memory OUT
//! person|place|conversation` and refuses them (measured, not assumed). Nothing here reads them
//! to decide anything, and nothing should: they are the source graph, and the runtime has no journal.
//!
//! What the export actually holds, measured rather than remembered: 21 edges, with `in` on
//! `journal`, `decision`, `finding`, `note`, `person`, `remediation` and `runbook`, and `out` on
//! `host`, `task_ref`, `service`, `infra`, `journal`, `person` and `project`. Five of the 21 carry
//! an `at`; the rest do not, which is why [`JournalEdge::at`] is optional and why an edge with no
//! time is not hidden behind those that have one.
//!
//! This module is the one door to them anyway, for two reasons. A table with no reader is a table
//! nobody can check survived the move, and a report that says "edges preserved" is only worth
//! something if a person can look. And a later decision — widen `about`, or model the journal —
//! needs a typed way in rather than ad-hoc SQL.
//!
//! Reading refuses rather than smooths: a row with no `in`/`out` is an error, and so is one whose
//! `at` is present but not a datetime — an edge that lost its time must not look like an edge that
//! never had one.

use chrono::{DateTime, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::SurrealRunStore;

/// One of the kept edges, as it was kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEdge {
    /// The record id it was given on import.
    pub id: String,
    /// Its `in`, verbatim: a `journal:<id>` in the source's namespace.
    pub from: String,
    /// Its `out`, verbatim: a `task_ref:<id>` or a `host:<id>`.
    pub to: String,
    /// When the edge was made, as the source wrote it, when it did.
    pub at: Option<DateTime<Utc>>,
}

/// The kept edges, read-only.
#[derive(Debug, Clone)]
pub struct Kept {
    store: SurrealRunStore,
}

impl Kept {
    /// The kept edges in `store`'s database.
    pub fn new(store: SurrealRunStore) -> Self {
        Self { store }
    }

    /// At most `limit` edges, by id, oldest id first.
    ///
    /// Ordered by id rather than time because `at` is optional here: the source wrote datetime strings
    /// on some rows and not others, and a missing time must not hide an edge.
    pub async fn journal_edges(&self, limit: usize) -> Result<Vec<JournalEdge>> {
        let limit = limit.max(1);
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, in AS from, out AS to, at FROM pots_about \
                 ORDER BY id LIMIT {limit};"
            ))
            .await?;
        let rows = answer.as_array().cloned().unwrap_or_default();
        let mut edges = Vec::with_capacity(rows.len());
        for row in &rows {
            // Not `filter_map`: a row that does not say where it goes is a row nobody can
            // check survived, and dropping it would make `journal_edge_count` disagree with
            // what this answered.
            let edge = match edge(row) {
                Ok(Some(edge)) => edge,
                // A row that does not say where it goes is a row nobody can check survived, and
                // dropping it would make `journal_edge_count` disagree with what this answered.
                Ok(None) => {
                    return Err(Error::Store(format!(
                        "a kept pots edge is not readable: {}",
                        row.get("id").and_then(Value::as_str).unwrap_or("(no id)")
                    )));
                }
                // A damaged `at` is named as what it is, not reported as a row with no time.
                Err(error) => return Err(Error::Store(error)),
            };
            edges.push(edge);
        }
        Ok(edges)
    }

    /// How many edges were kept.
    pub async fn journal_edge_count(&self) -> Result<usize> {
        let answer = self
            .store
            .execute("SELECT count() FROM pots_about GROUP ALL;")
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("count"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize)
    }
}

/// One kept row, or `None` when it is not an edge at all (no id, no `from`, no `to`).
///
/// A missing `at` and an `at` that is not a datetime are different facts, and only one of them is
/// fine: the source wrote a time on some rows and none on others, so absent is `None`; a present value
/// that does not parse means the row was damaged somewhere, and reporting it as “no time” would
/// hide that behind the same `None`. That case is the error, named by the edge's id.
fn edge(row: &Value) -> std::result::Result<Option<JournalEdge>, String> {
    let Some(id) = row.get("id").and_then(Value::as_str) else {
        return Ok(None);
    };
    let (Some(from), Some(to)) = (
        row.get("from").and_then(Value::as_str),
        row.get("to").and_then(Value::as_str),
    ) else {
        return Ok(None);
    };
    let at = match row.get("at") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(
            DateTime::parse_from_rfc3339(text)
                .map_err(|error| {
                    format!("the kept pots edge `{id}` has an `at` that is not a datetime (`{text}`): {error}")
                })?
                .with_timezone(&Utc),
        ),
        Some(other) => {
            return Err(format!(
                "the kept pots edge `{id}` has an `at` that is not a string: {other}"
            ));
        }
    };
    Ok(Some(JournalEdge {
        id: id.to_string(),
        from: from.to_string(),
        to: to.to_string(),
        at,
    }))
}

/// The edges as one line each, for a log line or a report.
impl JournalEdge {
    /// `from -> to`, with the id when it helps.
    pub fn line(&self) -> String {
        format!("{} -> {}", self.from, self.to)
    }
}
