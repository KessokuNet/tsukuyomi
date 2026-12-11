//! What the pots import kept that this runtime does not otherwise model.
//!
//! `pots_about` (0012) holds pots' own edges, copied verbatim when the store was migrated. They
//! are provenance, not memory edges: this runtime's `about` is `IN memory OUT
//! person|place|conversation` and refuses them (measured, not assumed). Nothing here reads them
//! to decide anything, and nothing should: they are pots' graph, and the runtime has no journal.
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

use chrono::{DateTime, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::SurrealRunStore;

/// One of pots' edges, as it was kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEdge {
    /// The record id it was given on import.
    pub id: String,
    /// Its `in`, verbatim: a `journal:<id>` in pots' own namespace.
    pub from: String,
    /// Its `out`, verbatim: a `task_ref:<id>` or a `host:<id>`.
    pub to: String,
    /// When the edge was made, as pots wrote it, when it wrote one.
    pub at: Option<DateTime<Utc>>,
}

/// The kept pots edges, read-only.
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
    /// Ordered by id rather than time because `at` is optional here: pots wrote datetime strings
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
            let edge = edge(row).ok_or_else(|| {
                Error::Store(format!(
                    "a kept pots edge is not readable: {}",
                    row.get("id").and_then(Value::as_str).unwrap_or("(no id)")
                ))
            })?;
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

fn edge(row: &Value) -> Option<JournalEdge> {
    Some(JournalEdge {
        id: row.get("id")?.as_str()?.to_string(),
        from: row.get("from")?.as_str()?.to_string(),
        to: row.get("to")?.as_str()?.to_string(),
        at: row
            .get("at")
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc)),
    })
}

/// The edges as one line each, for a log line or a report.
impl JournalEdge {
    /// `from -> to`, with the id when it helps.
    pub fn line(&self) -> String {
        format!("{} -> {}", self.from, self.to)
    }
}
