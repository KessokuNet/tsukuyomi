//! The memory's vectors: which texts still need one, where a vector is kept, and which kept
//! texts are nearest a question's.
//!
//! The database is the backlog. A text needs a vector when no `embedding` row for its record
//! and column holds the sha256 of the text as it is now, so a restart, a crash or an endpoint
//! that was down loses nothing: the next sweep finds the same texts again. One row per record
//! and column, keyed `embedding:[record, column]`, so a changed text replaces its vector.
//!
//! What is embedded: the `text` of `memory`, the user's and the assistant's words in `entry`,
//! and the `text` column of every table the bot made for itself. The loop's other tables are
//! its bookkeeping, not anything anyone said.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::memory::{Hit, at, identifier, plain, reason};
use crate::{Memories, StatementResult};

/// The vector width `embedding`'s index holds (`database/schema/0005_knowledge.surql`).
pub const DIMENSIONS: usize = 1024;

/// The most characters of a text that are embedded; the hash is still of the whole text.
const EMBEDDED_CHARS: usize = 6_000;

/// Tables that are never embedded: the loop's bookkeeping, relations, and the vectors
/// themselves. `entry` is not here: its user and assistant rows are embedded, by their own
/// query.
const UNEMBEDDED: &[&str] = &[
    "about",
    "carried",
    "child",
    "cited",
    "conversation",
    "embedding",
    "routine",
    "routine_run",
    "run",
    "schema_migration",
    "span",
    "spawned",
    "step",
    "timer",
    "tool_call",
    "trace",
    "verdict",
    "wake",
];

/// A text that has no vector for what it says now.
#[derive(Debug, Clone, PartialEq)]
pub struct Pending {
    /// `table:key`.
    pub source: String,
    /// The column it came from.
    pub column: String,
    /// What to embed: the text, cut at a length an embedding model takes.
    pub text: String,
    /// sha256 of the whole text, as the database computed it.
    pub hash: String,
    /// When the row was written, for `entry`, whose rows are swept by time.
    pub at: Option<DateTime<Utc>>,
}

impl Memories {
    /// The tables whose `text` may need a vector, besides `entry`.
    pub async fn embedded_tables(&self) -> Result<Vec<String>> {
        let info = self.sql("INFO FOR DB;", &[]).await?;
        let mut tables: Vec<String> = info
            .first()
            .and_then(|answer| answer.result.get("tables"))
            .and_then(Value::as_object)
            .map(|tables| tables.keys().cloned().collect())
            .unwrap_or_default();
        tables.retain(|table| {
            identifier(table) && table != "entry" && !UNEMBEDDED.contains(&table.as_str())
        });
        tables.sort();
        Ok(tables)
    }

    /// Up to `limit` texts of `table` without a current vector.
    #[tracing::instrument(name = "embedding.pending", level = "debug", skip(self), fields(found))]
    pub async fn pending(&self, table: &str, limit: usize) -> Result<Vec<Pending>> {
        if !identifier(table) {
            return Err(Error::Store(format!("`{table}` is not a table name")));
        }
        let query = format!(
            "SELECT <string> id AS id, text, crypto::sha256(text) AS hash FROM {table} \
             WHERE {} LIMIT {limit};",
            stale("text")
        );
        let rows = self.rows(&query, &[]).await?;
        tracing::Span::current().record("found", rows.len());
        Ok(rows)
    }

    /// Up to `limit` of the user's and the assistant's entries written at or after `since`
    /// without a current vector, oldest first.
    #[tracing::instrument(
        name = "embedding.pending",
        level = "debug",
        skip(self),
        fields(table = "entry", found)
    )]
    pub async fn pending_entries(
        &self,
        since: Option<DateTime<Utc>>,
        limit: usize,
    ) -> Result<Vec<Pending>> {
        let mut vars = Vec::new();
        let mut when = String::new();
        if let Some(since) = since {
            when.push_str(" AND at >= <datetime> $since");
            let since = since.to_rfc3339_opts(SecondsFormat::AutoSi, true);
            vars.push(("since".to_string(), Value::String(since)));
        }
        let query = format!(
            "SELECT <string> id AS id, text, crypto::sha256(text) AS hash, <string> at AS at \
             FROM entry WHERE role INSIDE ['user', 'assistant']{when} AND {} \
             ORDER BY at LIMIT {limit};",
            stale("text")
        );
        let rows = self.rows(&query, &vars).await?;
        tracing::Span::current().record("found", rows.len());
        Ok(rows)
    }

    /// Keep `vectors[i]` as the vector of `texts[i]`, made by `model`.
    #[tracing::instrument(
        name = "embedding.put",
        level = "debug",
        skip(self, texts, vectors),
        fields(rows = texts.len())
    )]
    pub async fn put_vectors(
        &self,
        texts: &[Pending],
        vectors: &[Vec<f32>],
        model: &str,
    ) -> Result<()> {
        if texts.len() != vectors.len() {
            return Err(Error::Store(format!(
                "{} texts and {} vectors",
                texts.len(),
                vectors.len()
            )));
        }
        if let Some(wrong) = vectors.iter().find(|vector| vector.len() != DIMENSIONS) {
            return Err(Error::Store(format!(
                "the embedding model answered {} dimensions and the index holds {DIMENSIONS}",
                wrong.len()
            )));
        }
        let rows: Vec<Value> = texts
            .iter()
            .zip(vectors)
            .map(|(pending, vector)| {
                let document =
                    serde_json::json!({ "source": pending.source, "column": pending.column });
                serde_json::json!({
                    "s": pending.source,
                    "c": pending.column,
                    "h": pending.hash,
                    "t": pending.text,
                    "d": document.to_string(),
                    "v": vector,
                })
            })
            .collect();
        // The rows go in the body rather than as a variable: 1024 floats a row is past what
        // a query string carries.
        let query = format!(
            "FOR $r IN {} {{\n\
               UPSERT type::record('embedding', [type::record($r.s), $r.c]) CONTENT {{\n\
                 source: type::record($r.s), column: $r.c, hash: $r.h, embedded_text: $r.t,\n\
                 document: $r.d, embedding: $r.v, model: $model\n\
               }};\n\
             }};",
            Value::Array(rows)
        );
        let answers = self
            .sql(
                &query,
                &[("model".to_string(), Value::String(model.to_string()))],
            )
            .await?;
        match answers.iter().find(|answer| !answer.ok()) {
            Some(failed) => Err(Error::Store(format!(
                "the vectors were not kept: {}",
                reason(failed)
            ))),
            None => Ok(()),
        }
    }

    /// Drop the vectors of records that are gone. Answers how many went.
    #[tracing::instrument(name = "embedding.prune", level = "debug", skip(self))]
    pub async fn prune_vectors(&self) -> Result<usize> {
        let answers = self
            .sql(
                "DELETE embedding WHERE !record::exists(source) RETURN BEFORE;",
                &[],
            )
            .await?;
        let answer = answers
            .first()
            .ok_or_else(|| Error::Store("the database said nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Store(reason(answer)));
        }
        Ok(answer.result.as_array().map_or(0, Vec::len))
    }

    /// The `limit` kept texts nearest `vector`, nearest first, as recall's vector pass: a
    /// superseded memory is left out, and with `about` only memories about that address are
    /// kept. A vector whose `hash` no longer matches the sha256 of its row's `text` as it
    /// stands — the text changed and the sweep has not re-embedded it yet — is not served:
    /// read-time freshness, so a stale vector cannot answer for words that are no longer
    /// there. The row itself may still be found by the word passes, which read the text
    /// as it is. (The sweep embeds the `text` column today, so that is the column the
    /// check hashes; a future column extends it here, in one place.)
    pub(crate) fn nearest_query(vector: &[f32], about: bool, limit: usize, logs: bool) -> String {
        // The index is approximate and the filters come after it, so it is asked for more
        // than is kept.
        let k = (limit * 4).max(40);
        let literal = Value::from(vector.to_vec());
        let mut filter = String::from(
            "record::exists(source) AND (record::tb(source) != 'memory' OR source.superseded_by IS NONE)",
        );
        if !logs {
            // `source` is what the inner select projects; `kind` is not, and a filter on a
            // field the subquery does not carry matches NONE and drops nothing.
            filter.push_str(" AND record::tb(source) != 'entry'");
        }
        if about {
            filter.push_str(
                " AND source INSIDE (SELECT VALUE in FROM about WHERE out.address = $about)",
            );
        }
        // Freshness is on the row as it stands, checked with the same hash the sweep
        // writes: `crypto::sha256(source.text) = hash`.
        filter.push_str(" AND crypto::sha256(source.text) = hash");
        format!(
            "SELECT * FROM (\
               SELECT <string> source AS id, source, column, hash, <string> source.at AS at, \
                      embedded_text AS text, vector::distance::knn() AS distance \
               FROM embedding WHERE embedding <|{k},64|> {literal}\
             ) WHERE {filter} ORDER BY distance LIMIT {limit};"
        )
    }

    /// The nearest pass's rows as hits, nearest first, scored by rank. A row's
    /// `distance` arrives as cosine distance for the rerank's similarity signal.
    pub(crate) fn nearest_hits(answer: &StatementResult) -> Vec<Hit> {
        let rows = answer.result.as_array().cloned().unwrap_or_default();
        rows.iter()
            .filter_map(|row| {
                Some(Hit {
                    id: row.get("id")?.as_str()?.to_string(),
                    column: row
                        .get("column")
                        .and_then(Value::as_str)
                        .unwrap_or("text")
                        .to_string(),
                    text: row.get("text").map(plain).unwrap_or_default(),
                    score: 0.0,
                    bm25: None,
                    vector: row
                        .get("distance")
                        .and_then(Value::as_f64)
                        .map(|distance| (1.0 - distance).clamp(0.0, 1.0)),
                    hits: 0,
                    at: row.get("at").and_then(Value::as_str).and_then(at),
                })
            })
            .collect()
    }

    async fn rows(&self, query: &str, vars: &[(String, Value)]) -> Result<Vec<Pending>> {
        let answers = self.sql(query, vars).await?;
        let answer = answers
            .first()
            .ok_or_else(|| Error::Store("the database said nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Store(reason(answer)));
        }
        let rows = answer.result.as_array().cloned().unwrap_or_default();
        Ok(rows
            .iter()
            .filter_map(|row| {
                let text = row.get("text")?.as_str()?;
                Some(Pending {
                    source: row.get("id")?.as_str()?.to_string(),
                    column: "text".to_string(),
                    text: text.chars().take(EMBEDDED_CHARS).collect(),
                    hash: row.get("hash")?.as_str()?.to_string(),
                    at: row
                        .get("at")
                        .and_then(Value::as_str)
                        .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
                        .map(|at| at.with_timezone(&Utc)),
                })
            })
            .collect())
    }
}

/// The condition that `column` holds text whose vector is missing or out of date.
fn stale(column: &str) -> String {
    format!(
        "type::is_string({column}) AND string::len(string::trim({column})) > 0 \
         AND crypto::sha256({column}) != type::record('embedding', [id, '{column}']).hash"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_nearest_pass_asks_for_more_than_it_keeps_and_filters_after() {
        let query = Memories::nearest_query(&[0.5, 0.25], false, 8, true);
        assert!(query.contains("<|40,64|> [0.5,0.25]"), "{query}");
        assert!(query.contains("source.superseded_by IS NONE"), "{query}");
        assert!(!query.contains("$about"), "{query}");
        assert!(query.ends_with("ORDER BY distance LIMIT 8;"), "{query}");
        // What a turn is given leaves the conversation log out; what the bot asks for does
        // not.
        let known = Memories::nearest_query(&[0.5], false, 8, false);
        assert!(known.contains("record::tb(source) != 'entry'"), "{known}");
        assert!(!query.contains("record::tb(source) != 'entry'"), "{query}");

        let about = Memories::nearest_query(&[0.5], true, 20, true);
        assert!(about.contains("<|80,64|>"), "{about}");
        assert!(about.contains("out.address = $about"), "{about}");
        // Read-time freshness: a vector whose hash no longer matches its row's text
        // as it stands is not served, whichever form the pass takes.
        for query in [&query, &known, &about] {
            assert!(
                query.contains("crypto::sha256(source.text) = hash"),
                "{query}"
            );
        }
    }

    #[test]
    fn a_stale_text_is_one_whose_vector_holds_another_hash() {
        let condition = stale("text");
        assert!(
            condition
                .contains("crypto::sha256(text) != type::record('embedding', [id, 'text']).hash"),
            "{condition}"
        );
    }
}
