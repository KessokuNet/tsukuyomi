//! The bot's memory and its own tables, as the memory tools reach them.
//!
//! Three doors, all over the HTTP `/sql` endpoint:
//!
//! * [`Memories::sql`] — SurrealQL as the bot writes it, every statement's answer back. The
//!   database is freeform on purpose: the bot makes a table when the data needs one and
//!   relates records with `RELATE`, so the door is freeform too, bounded only in time.
//! * [`Memories::remember`] and [`Memories::forget`] — one fact in `memory`, kept on purpose,
//!   optionally `about` a person.
//! * [`Memories::recall`] — fulltext over `memory` and over every other table the bot has
//!   given a `FULLTEXT` index, one pass per indexed column, merged by reciprocal rank as the
//!   `db_recall` merges. A table the bot makes becomes searchable the moment it indexes a
//!   column; nothing has to be registered.
//!
//!
//! With a question's vector, recall adds a pass over `embedding` (see [`crate::embedding`]):
//! the kept texts nearest in meaning, the transcript's words among them, fused with the word
//! passes by the same rank.
//!
//! Fusion is the `db_recall` merge, then a rerank over the signals the passes already
//! produced: each candidate's evidence is its best BM25 score, saturated, or its cosine
//! similarity, the two combined when both matched; the exposed score blends that evidence
//! with the fused rank. Candidates below [`RELEVANCE_FLOOR`] are dropped — similarity always
//! has a best match, and a best match is not an answer. Within a score band the count of
//! recalls that have returned the record (`memory_hit`, the hit counts) and then recency
//! order the rest, which is the `byUse` ordering. A vector whose hash no longer matches its row's
//! text is not served at all (see [`crate::embedding`]); the row may still be found by words.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::{StatementResult, SurrealRunStore};

/// Tables recall never searches by words: the loop's own bookkeeping and the conversation
/// log (whose lines are reachable through the vector pass alone, and for a turn not at
/// all: `recall_known` keeps them out of that pass too). `rule` is excluded too, but for
/// a different reason: standing rules are RAG'd into the prompt by their own path
/// (`crate::rules`), not by the memory card. The bot reads the log with SQL when it
/// wants it.
const UNSEARCHED: &[&str] = &["entry", "span", "trace", "step", "tool_call", "rule"];

/// Reciprocal rank fusion's constant, the literature's and this store's.
const RRF_K: f64 = 60.0;

/// The relevance floor, on the reranked score in [`Hit::score`]: below this a candidate is
/// the store answering a question it has nothing for, and is not returned — to the `recall`
/// tool or to a turn's auto-recall card alike. The earlier version used a memory backend's
/// `MIN_SCORE` (0.55 on that backend's similarity); ours is on the blended score below, so
/// 0.40 there is the same refusal of nearest-neighbour noise: a lone far vector match or one
/// weak common word cannot reach it, a real match on either signal can.
pub const RELEVANCE_FLOOR: f64 = 0.40;

/// How much of the reranked score is evidence (the signals) and how much is fused rank.
const EVIDENCE_WEIGHT: f64 = 0.75;

/// BM25 scores saturate against this: `score / (score + BM25_SCALE)`, so a single weak term
/// is worth little and matching terms keep adding up towards one. The scale is in
/// SurrealDB `search::score` units, measured, not imagined: one exact term in a
/// one-row corpus scores about 0.29, and terms add from there. At 0.3 a hit needs
/// roughly 0.17 of BM25 to clear the floor at rank zero — a real match on a word that
/// says something, not one common word in a long text.
const BM25_SCALE: f64 = 0.3;

/// Scores within this of each other are the same band when ordering, as the `byUse` ordering:
/// the store's decimals are noise, a record's use is not.
const BAND: f64 = 0.05;

/// Words too common to search on.
const STOP: &[&str] = &[
    "a", "about", "an", "and", "are", "as", "at", "be", "by", "did", "do", "does", "for", "from",
    "had", "has", "have", "how", "i", "in", "is", "it", "its", "me", "my", "of", "on", "or",
    "that", "the", "their", "they", "this", "to", "was", "we", "were", "what", "when", "where",
    "which", "who", "why", "with", "you", "your",
];

/// The most terms a question is searched on.
const MAX_TERMS: usize = 8;

/// The memory tools' way into the database.
#[derive(Debug, Clone)]
pub struct Memories {
    store: SurrealRunStore,
    wait: Duration,
}

/// A fact `remember` kept, or found already kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// `memory:<key>`.
    pub id: String,
    /// False when the same text was already kept.
    pub created: bool,
}

/// One record recall found.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    /// `table:key`.
    pub id: String,
    /// The column that matched.
    pub column: String,
    /// That column's text.
    pub text: String,
    /// The reranked score, evidence and fused rank blended into `[0, 1]`: higher is
    /// better, comparable within one answer only. Always at least [`RELEVANCE_FLOOR`].
    pub score: f64,
    /// The best BM25 score across the word passes that matched, when one did.
    pub bm25: Option<f64>,
    /// The best cosine similarity (`1 - distance`) across fresh vector matches, when
    /// one did.
    pub vector: Option<f64>,
    /// How many recalls have returned this record before this one (`memory_hit`); never
    /// recalled is 0, and then a reader says nothing of it.
    pub hits: u64,
    /// When the record was written, when its table carries an `at`.
    pub at: Option<DateTime<Utc>>,
}

impl Memories {
    /// The memory in `store`'s database, every request bounded by `wait`.
    pub fn new(store: SurrealRunStore, wait: Duration) -> Self {
        Self { store, wait }
    }

    /// Run `query` with `vars` as `$variables` and answer with every statement's result.
    pub async fn sql(&self, query: &str, vars: &[(String, Value)]) -> Result<Vec<StatementResult>> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(name, value)| (name.clone(), value.to_string()))
            .collect();
        self.store.request(query, &vars, Some(self.wait)).await
    }

    /// Keep `text` as a memory of `kind`, `quoted` when it is someone's words, and `about` a
    /// person when an address is given. The same text, still standing, is the same memory.
    pub async fn remember(
        &self,
        text: &str,
        kind: &str,
        quoted: bool,
        about: Option<&str>,
    ) -> Result<Kept> {
        let mut vars = vec![
            var("text", text),
            var("kind", kind),
            ("quoted".to_string(), Value::Bool(quoted)),
        ];
        let known = self
            .sql(
                "SELECT VALUE <string> id FROM memory WHERE text = $text AND superseded_by IS NONE LIMIT 1;",
                &vars[..1],
            )
            .await?;
        if let Some(id) = known
            .first()
            .filter(|answer| answer.ok())
            .and_then(|answer| answer.result.get(0))
            .and_then(Value::as_str)
        {
            return Ok(Kept {
                id: id.to_string(),
                created: false,
            });
        }

        let mut query = String::from(
            "BEGIN TRANSACTION;\n\
             LET $m = (CREATE ONLY memory CONTENT { text: $text, kind: $kind, quoted: $quoted }).id;\n",
        );
        if let Some(address) = about {
            let channel = address
                .split_once(':')
                .map(|(channel, _)| channel)
                .filter(|channel| !channel.is_empty())
                .ok_or_else(|| {
                    Error::Tool(format!(
                        "`{address}` is not an address: it starts with its channel and a colon, like discord:@123"
                    ))
                })?;
            vars.push(var("about", address));
            vars.push(var("channel", channel));
            query.push_str(
                "LET $who = (SELECT VALUE id FROM person WHERE address = $about LIMIT 1)[0]\n\
                     ?? (SELECT VALUE id FROM place WHERE address = $about LIMIT 1)[0]\n\
                     ?? (CREATE ONLY person CONTENT { address: $about, channel: $channel }).id;\n\
                 RELATE $m->about->$who;\n",
            );
        }
        query.push_str("RETURN <string> $m;\nCOMMIT TRANSACTION;");

        let answers = self.sql(&query, &vars).await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the memory was not kept: {}",
                reason(failed)
            )));
        }
        let id = answers
            .iter()
            .rev()
            .find_map(|answer| {
                answer
                    .result
                    .as_str()
                    .filter(|id| id.starts_with("memory:"))
            })
            .ok_or_else(|| Error::Store("the database kept the memory but said nothing".into()))?;
        Ok(Kept {
            id: id.to_string(),
            created: true,
        })
    }

    /// Delete the memory `id` (`memory:<key>`) and its links. Answers whether it was there.
    pub async fn forget(&self, id: &str) -> Result<bool> {
        let key = id
            .strip_prefix("memory:")
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                Error::Tool(format!(
                    "`{id}` is not a memory's id: forget takes the `memory:…` id recall gave"
                ))
            })?;
        let key = key.trim_matches(['`', '⟨', '⟩']);
        let answers = self
            .sql(
                "LET $m = type::record('memory', $key);\n\
                 LET $was = record::exists($m);\n\
                 DELETE about WHERE in = $m; DELETE cited WHERE in = $m; DELETE $m;\n\
                 RETURN $was;",
                &[var("key", key)],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the memory was not removed: {}",
                reason(failed)
            )));
        }
        Ok(answers.last().and_then(|answer| answer.result.as_bool()) == Some(true))
    }

    /// The name `address`'s `person` row carries, when it has one: the identity someone
    /// chose, which is not the id the platform handed out.
    pub async fn person_name(&self, address: &str) -> Result<Option<String>> {
        let answers = self
            .sql(
                "SELECT VALUE name FROM person WHERE address = $address LIMIT 1;",
                &[var("address", address)],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Store(reason(failed)));
        }
        Ok(answers
            .iter()
            .find(|answer| answer.ok())
            .and_then(|answer| answer.result.get(0))
            .and_then(Value::as_str)
            .filter(|name| !name.trim().is_empty())
            .map(str::to_string))
    }

    /// What the memory and the bot's indexed tables hold that bears on `question`, best first,
    /// at most `limit`. `about` narrows the memory to one person's or place's. `vector` is the
    /// question's embedding, when there is one: it adds the texts nearest in meaning.
    #[tracing::instrument(
        name = "memory.recall",
        level = "debug",
        skip(self, vector),
        fields(vector = vector.is_some(), terms, passes, hits)
    )]
    pub async fn recall(
        &self,
        question: &str,
        about: Option<&str>,
        limit: usize,
        vector: Option<&[f32]>,
    ) -> Result<Vec<Hit>> {
        self.recall_over(question, about, limit, vector, true).await
    }

    /// The same search over what the bot *knows* — its memories and the tables it made —
    /// leaving the conversation log out. This is what a turn is given before it runs: a
    /// transcript is where the bot is, and another channel's messages pushed into this one's
    /// prompt are not recall, they are eavesdropping. `recall` still searches the log, because
    /// the bot may ask what was said.
    pub async fn recall_known(
        &self,
        question: &str,
        about: Option<&str>,
        limit: usize,
        vector: Option<&[f32]>,
    ) -> Result<Vec<Hit>> {
        self.recall_over(question, about, limit, vector, false)
            .await
    }

    /// The search both forms share; `logs` says whether the conversation's own entries are
    /// part of what may match.
    async fn recall_over(
        &self,
        question: &str,
        about: Option<&str>,
        limit: usize,
        vector: Option<&[f32]>,
        logs: bool,
    ) -> Result<Vec<Hit>> {
        let terms = terms(question);
        let mut passes = if terms.is_empty() {
            Vec::new()
        } else {
            self.passes(about.is_some()).await?
        };
        let words = passes.len();
        let span = tracing::Span::current();
        span.record("terms", terms.join(" "));
        if vector.is_some() {
            passes.push(("embedding".to_string(), String::new()));
        }
        if passes.is_empty() {
            return Ok(Vec::new());
        }
        let mut vars: Vec<(String, Value)> = terms
            .iter()
            .enumerate()
            .map(|(index, term)| var(&format!("t{index}"), term))
            .collect();
        if let Some(about) = about {
            vars.push(var("about", about));
        }
        let mut query: Vec<String> = passes[..words]
            .iter()
            .map(|(table, column)| pass(table, column, terms.len(), about.is_some(), limit))
            .collect();
        if let Some(vector) = vector {
            query.push(Self::nearest_query(vector, about.is_some(), limit, logs));
        }
        span.record("passes", passes.len());
        let answers = self.sql(&query.join("\n"), &vars).await?;

        // Reciprocal rank fusion: each pass ranks its own rows, and a row found by several
        // passes adds up. A pass that failed (an index dropped mid-way) only costs its rows.
        // `Hit::score` carries the fused rank until the rerank rewrites it; `bm25`,
        // `vector` and `at` keep the best signal each pass saw for the row.
        let mut fused: HashMap<String, Hit> = HashMap::new();
        for (index, ((table, column), answer)) in passes.iter().zip(&answers).enumerate() {
            if !answer.ok() {
                tracing::debug!(table, column, why = %reason(answer), "a recall pass failed");
                continue;
            }
            let ranked: Vec<Hit> = if index < words {
                let rows = answer.result.as_array().cloned().unwrap_or_default();
                rows.iter()
                    .filter_map(|row| {
                        Some(Hit {
                            id: row.get("id")?.as_str()?.to_string(),
                            column: column.clone(),
                            text: row.get("text").map(plain).unwrap_or_default(),
                            score: 0.0,
                            // A match whose score did not arrive is one weak term:
                            // the term is in the text even if its number is not here.
                            bm25: row.get("score").and_then(Value::as_f64).or(Some(1.0)),
                            vector: None,
                            hits: 0,
                            at: row.get("at").and_then(Value::as_str).and_then(at),
                        })
                    })
                    .collect()
            } else {
                Self::nearest_hits(answer)
            };
            tracing::debug!(table, column, rows = ranked.len(), "recall pass");
            for (rank, hit) in ranked.into_iter().enumerate() {
                let gain = 1.0 / (RRF_K + rank as f64 + 1.0);
                fused.entry(hit.id.clone()).and_modify(|kept| {
                    kept.score += gain;
                    kept.bm25 = best(kept.bm25, hit.bm25);
                    kept.vector = best(kept.vector, hit.vector);
                    kept.at = best(kept.at, hit.at);
                }).or_insert(Hit { score: gain, ..hit });
            }
        }
        // Rerank, drop what is below the floor, then attach the counts of previous
        // recalls: within a score band, what has answered more — and then what is
        // newer — comes first, the `byUse` order.
        let mut hits = rerank(fused.into_values().collect());
        let ids: Vec<String> = hits.iter().map(|hit| hit.id.clone()).collect();
        let counts = self.hit_counts(&ids).await;
        for hit in &mut hits {
            hit.hits = counts.get(&hit.id).copied().unwrap_or(0);
        }
        order(&mut hits);
        hits.truncate(limit);
        span.record("hits", hits.len());
        // This recall returning them is a use; a count not made never fails the read
        // it came from, as the hit record requires.
        let shown: Vec<String> = hits.iter().map(|hit| hit.id.clone()).collect();
        self.record_hits(&shown).await;
        Ok(hits)
    }

    /// Every `(table, column)` with a fulltext index that recall searches: only `memory` when
    /// the question is about someone, since only memories have an `about`.
    async fn passes(&self, about: bool) -> Result<Vec<(String, String)>> {
        if about {
            return Ok(vec![("memory".to_string(), "text".to_string())]);
        }
        let info = self.sql("INFO FOR DB;", &[]).await?;
        let tables: Vec<String> = info
            .first()
            .and_then(|answer| answer.result.get("tables"))
            .and_then(Value::as_object)
            .map(|tables| tables.keys().cloned().collect())
            .unwrap_or_default();
        let tables: Vec<String> = tables
            .into_iter()
            .filter(|table| identifier(table) && !UNSEARCHED.contains(&table.as_str()))
            .collect();
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        let query: Vec<String> = tables
            .iter()
            .map(|table| format!("INFO FOR TABLE {table};"))
            .collect();
        let answers = self.sql(&query.join("\n"), &[]).await?;
        let mut passes = Vec::new();
        for (table, answer) in tables.iter().zip(&answers) {
            let indexes = answer.result.get("indexes").and_then(Value::as_object);
            for definition in indexes.into_iter().flat_map(|indexes| indexes.values()) {
                if let Some(column) = definition.as_str().and_then(fulltext_column) {
                    passes.push((table.clone(), column));
                }
            }
        }
        Ok(passes)
    }

    /// How many previous recalls returned each of `ids` (`memory_hit`); an id never
    /// recalled, or a store with no such table yet, is absent — no counts is the same
    /// as none yet, and the read is ranked by score alone.
    async fn hit_counts(&self, ids: &[String]) -> HashMap<String, u64> {
        if ids.is_empty() {
            return HashMap::new();
        }
        let query = format!(
            "SELECT memory_id, hits FROM memory_hit WHERE memory_id IN {};",
            serde_json::to_string(&ids.to_vec()).unwrap_or_else(|_| "[]".into())
        );
        let mut found = HashMap::new();
        match self.sql(&query, &[]).await {
            Ok(answers) => {
                for row in answers
                    .first()
                    .filter(|answer| answer.ok())
                    .and_then(|answer| answer.result.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let (Some(id), Some(hits)) = (
                        row.get("memory_id").and_then(Value::as_str),
                        row.get("hits").and_then(Value::as_u64),
                    ) {
                        found.insert(id.to_string(), hits);
                    }
                }
            }
            Err(error) => tracing::debug!(%error, "hit counts could not be read"),
        }
        found
    }

    /// One use for each id, written after the recall that returned them. Best effort:
    /// a count that was not made does not fail the recall it came from.
    async fn record_hits(&self, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        let query = format!(
            "FOR $r IN {} {{\n\
               UPSERT type::record('memory_hit', $r) SET memory_id = $r, hits = (hits ?? 0) + 1, last_hit = time::now();\n\
             }};",
            serde_json::to_string(&ids.to_vec()).unwrap_or_else(|_| "[]".into())
        );
        match self.sql(&query, &[]).await {
            Ok(answers) if answers.iter().all(|answer| answer.ok()) => {}
            Ok(answers) => {
                if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
                    tracing::debug!(why = %reason(failed), "hit counts could not be recorded");
                }
            }
            Err(error) => tracing::debug!(%error, "hit counts could not be recorded"),
        }
    }
}

/// One pass: the rows of `table` whose `column` matches any term, best BM25 first.
fn pass(table: &str, column: &str, terms: usize, about: bool, limit: usize) -> String {
    let matches: Vec<String> = (0..terms)
        .map(|index| format!("{column} @{index}@ $t{index}"))
        .collect();
    let score: Vec<String> = (0..terms)
        .map(|index| format!("search::score({index})"))
        .collect();
    let mut filter = format!("({}) AND superseded_by IS NONE", matches.join(" OR "));
    if about {
        filter.push_str(" AND id INSIDE (SELECT VALUE in FROM about WHERE out.address = $about)");
    }
    format!(
        "SELECT <string> id AS id, {column} AS text, {} AS score, <string> at AS at FROM {table} WHERE {filter} ORDER BY score DESC LIMIT {limit};",
        score.join(" + ")
    )
}

/// The column a `DEFINE INDEX … FIELDS <column> FULLTEXT …` indexes, when it is one.
fn fulltext_column(definition: &str) -> Option<String> {
    if !definition.contains(" FULLTEXT ") {
        return None;
    }
    let after = definition.split_once(" FIELDS ")?.1;
    let column = after.split_whitespace().next()?.trim_end_matches(',');
    // A column path the query can name as it stands: `body`, `notes.text`.
    let fine = !column.is_empty() && column.split('.').all(identifier);
    fine.then(|| column.to_string())
}

/// Whether `name` can stand in a query unquoted.
pub(crate) fn identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// The words of a question worth searching on: lowercase, no stop words, no repeats.
pub(crate) fn terms(question: &str) -> Vec<String> {
    let mut terms: Vec<String> = Vec::new();
    for word in question
        .split(|c: char| !c.is_alphanumeric())
        .map(str::to_lowercase)
        .filter(|word| word.chars().count() >= 2 && !STOP.contains(&word.as_str()))
    {
        if !terms.contains(&word) {
            terms.push(word);
        }
        if terms.len() == MAX_TERMS {
            break;
        }
    }
    terms
}

/// A text value as text, anything else as its JSON.
pub(crate) fn plain(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Why a statement failed.
pub(crate) fn reason(answer: &StatementResult) -> String {
    plain(&answer.result)
}

fn var(name: &str, value: &str) -> (String, Value) {
    (name.to_string(), Value::String(value.to_string()))
}

/// The later of two optional signals; `None` is no signal, never the best one.
fn best<T: PartialOrd + Copy>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(a), Some(b)) => Some(if b > a { b } else { a }),
        (a, None) => a,
        (None, b) => b,
    }
}

/// A datetime the database wrote as text, `Utc` when it parses.
pub(crate) fn at(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

/// A BM25 score saturated into `[0, 1)`: matching terms keep adding up, one weak
/// common word is worth little.
fn saturated(score: Option<f64>) -> Option<f64> {
    score.map(|score| {
        let score = score.max(0.0);
        score / (score + BM25_SCALE)
    })
}

/// What a candidate's own signals say, before rank: the better of its word and
/// meaning evidence, the two combined when both matched — a row found by words and
/// meaning is likelier an answer than either alone says.
fn evidence(hit: &Hit) -> f64 {
    let words = saturated(hit.bm25);
    let meaning = hit.vector.map(|sim| sim.clamp(0.0, 1.0));
    match (words, meaning) {
        (Some(words), Some(meaning)) => 1.0 - (1.0 - words) * (1.0 - meaning),
        (Some(words), None) => words,
        (None, Some(meaning)) => meaning,
        (None, None) => 0.0,
    }
}

/// The rerank over fused candidates: `Hit::score` stops being the fused rank and
/// becomes the blend of evidence and rank, and anything under
/// [`RELEVANCE_FLOOR`] is dropped. A rank the fusion assigned is in `score` on
/// entry; nothing else about the hit changes.
fn rerank(mut hits: Vec<Hit>) -> Vec<Hit> {
    let top = 1.0 / (RRF_K + 1.0);
    for hit in &mut hits {
        let rank = hit.score / (hit.score + top);
        hit.score = EVIDENCE_WEIGHT * evidence(hit) + (1.0 - EVIDENCE_WEIGHT) * rank;
    }
    hits.retain(|hit| hit.score >= RELEVANCE_FLOOR);
    hits
}

/// Best first, within a score band: the record that has answered more recalls
/// first, then the newer, then the exact score, then the id so the order is
/// stable. The `byUse` ordering, with the fused blend as the score it bands.
fn order(hits: &mut [Hit]) {
    let band = |hit: &Hit| (hit.score / BAND).round() as i64;
    hits.sort_by(|a, b| {
        band(b)
            .cmp(&band(a))
            .then_with(|| b.hits.cmp(&a.hits))
            .then_with(|| b.at.cmp(&a.at))
            .then_with(|| b.score.total_cmp(&a.score))
            .then_with(|| a.id.cmp(&b.id))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_question_is_searched_on_its_words_that_say_something() {
        assert_eq!(
            terms("Where is the deploy host, and what is the deploy host's name?"),
            ["deploy", "host", "name"]
        );
        assert!(terms("is it?").is_empty());
    }

    #[test]
    fn a_fulltext_index_names_its_column_and_another_index_does_not() {
        let ft = "DEFINE INDEX note_ft ON note FIELDS body FULLTEXT ANALYZER a BM25(1.2,0.75)";
        assert_eq!(fulltext_column(ft).as_deref(), Some("body"));
        let unique = "DEFINE INDEX person_address ON person FIELDS address UNIQUE";
        assert_eq!(fulltext_column(unique), None);
        let odd = "DEFINE INDEX x ON t FIELDS `we ird` FULLTEXT ANALYZER a BM25";
        assert_eq!(
            fulltext_column(odd),
            None,
            "a column the query cannot name is skipped"
        );
    }

    #[test]
    fn a_pass_matches_any_term_and_scores_their_sum() {
        let query = pass("note", "body", 2, false, 5);
        assert!(query.contains("(body @0@ $t0 OR body @1@ $t1)"), "{query}");
        assert!(
            query.contains("search::score(0) + search::score(1) AS score"),
            "{query}"
        );
        assert!(query.ends_with("ORDER BY score DESC LIMIT 5;"), "{query}");
        assert!(pass("memory", "text", 1, true, 5).contains("out.address = $about"));
        assert!(query.contains("<string> at AS at"), "{query}");
    }

    /// A fused candidate: `rank` is its zero-based rank in the one pass that found
    /// it, so its score on entry is that pass's reciprocal-rank gain.
    fn candidate(id: &str, rank: usize, bm25: Option<f64>, vector: Option<f64>) -> Hit {
        Hit {
            id: id.to_string(),
            column: "text".to_string(),
            text: id.to_string(),
            score: 1.0 / (RRF_K + rank as f64 + 1.0),
            bm25,
            vector,
            hits: 0,
            at: None,
        }
    }

    #[test]
    fn the_rerank_drops_what_is_below_the_floor_and_keeps_a_real_match_on_either_signal() {
        let hits = rerank(vec![
            candidate("memory:weak-word", 0, Some(0.05), None),
            candidate("memory:far-vector", 0, None, Some(0.1)),
            candidate("memory:no-signal", 0, None, None),
            candidate("memory:words", 0, Some(0.9), None),
            candidate("memory:meaning", 0, None, Some(0.6)),
        ]);
        let ids: Vec<&str> = hits.iter().map(|hit| hit.id.as_str()).collect();
        assert_eq!(ids, ["memory:words", "memory:meaning"], "{hits:?}");
        assert!(hits.iter().all(|hit| hit.score >= RELEVANCE_FLOOR));
        assert!(hits.iter().all(|hit| (0.0..=1.0).contains(&hit.score)));
    }

    #[test]
    fn words_and_meaning_agreeing_is_more_than_either_alone() {
        // Each signal alone at this strength, at this rank, is below the floor;
        // together they are an answer.
        assert!(rerank(vec![candidate("memory:one", 5, Some(0.15), None)]).is_empty());
        assert!(rerank(vec![candidate("memory:one", 5, None, Some(0.3))]).is_empty());
        let both = rerank(vec![candidate("memory:both", 5, Some(0.15), Some(0.3))]);
        assert_eq!(both.len(), 1, "{both:?}");
        assert!(both[0].score > RELEVANCE_FLOOR, "{}", both[0].score);
    }

    #[test]
    fn within_a_band_uses_and_recency_order_what_the_score_ties() {
        let mut plain = candidate("memory:plain", 0, None, None);
        plain.score = 0.62;
        let mut used = candidate("memory:used", 0, None, None);
        used.score = 0.60;
        used.hits = 4;
        let mut newer = candidate("memory:newer", 0, None, None);
        newer.score = 0.61;
        newer.at = at("2026-01-02T00:00:00Z");
        let mut hits = vec![plain, used, newer];
        order(&mut hits);
        // One band (0.60–0.62 rounds together): the used record first, then the
        // newer, then the rest — never a clearly worse band.
        let ids: Vec<&str> = hits.iter().map(|hit| hit.id.as_str()).collect();
        assert_eq!(ids, ["memory:used", "memory:newer", "memory:plain"]);
    }
}
