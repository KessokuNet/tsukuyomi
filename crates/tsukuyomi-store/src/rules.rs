//! The bot's standing rules, one row per rule (database/schema/0026_rule.surql).
//!
//! The store's part ends at the rows: what a rule says is behavior, and how the
//! rules are set into a prompt — in what order, under what window, in what
//! wording — is the caller's, never built here. The bot amends the rows with
//! `memory_sql` (create, edit, delete); this read is all the runtime needs to
//! pick the amendments up on the next turn, with no redeploy.

use chrono::{DateTime, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::memory::{Hit, Memories, at, plain, reason, terms};

/// One standing rule, as its row stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    /// `rule:<key>`.
    pub id: String,
    /// The rule, as written. Trimming and phrasing are the prompt's business.
    pub text: String,
    /// When the rule was made; `None` when the row carries no readable `at`
    /// (the ordering reader treats it as the oldest, never as the newest).
    pub at: Option<DateTime<Utc>>,
}

impl Memories {
    /// Every standing rule, oldest first: the order they are read in, and the
    /// order they are dropped in when a small window cannot hold them all.
    ///
    /// A row missing its id or text is malformed (0026 requires both): name it
    /// and refuse, as held arrivals do — silently dropping a rule would take a
    /// standing instruction out of the prompt wearing a successful read's
    /// clothes. An unmigrated store (no `rule` table) is simply an error the
    /// caller logs and goes without, like a slow recall.
    pub async fn rules(&self) -> Result<Vec<Rule>> {
        let answers = self
            .sql(
                "SELECT <string> id AS id, text, at FROM rule ORDER BY at, id;",
                &[],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the rules were not read: {}",
                reason(answer)
            )));
        }
        let mut rules = Vec::new();
        for (index, row) in answer
            .result
            .as_array()
            .map(|rows| rows.iter().collect::<Vec<_>>())
            .unwrap_or_default()
            .into_iter()
            .enumerate()
        {
            rules.push(rule_of(row).map_err(|why| {
                Error::Store(format!("a rule row is malformed (row {index}): {why}: {row}"))
            })?);
        }
        Ok(rules)
    }

    /// The standing rules that bear on `question`, best first, at most `limit`.
    ///
    /// BM25 over `rule.text` only — rules are short standing instructions, so
    /// words are enough and there is no vector pass. An empty question (or one
    /// with no searchable terms) answers nothing.
    pub async fn search_rules(&self, question: &str, limit: usize) -> Result<Vec<Hit>> {
        let terms = terms(question);
        if terms.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let matches: Vec<String> = (0..terms.len())
            .map(|index| format!("text @{}@ $t{}", index, index))
            .collect();
        let score: Vec<String> = (0..terms.len())
            .map(|index| format!("search::score({})", index))
            .collect();
        let query = format!(
            "SELECT <string> id AS id, text, {} AS score, <string> at AS at \
             FROM rule WHERE {} ORDER BY score DESC LIMIT {};",
            score.join(" + "),
            matches.join(" OR "),
            limit
        );
        let vars: Vec<(String, Value)> = terms
            .iter()
            .enumerate()
            .map(|(index, term)| (format!("t{}", index), Value::String(term.clone())))
            .collect();
        let answers = self.sql(&query, &vars).await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the rules were not searched: {}",
                reason(answer)
            )));
        }
        let mut hits = Vec::new();
        for row in answer.result.as_array().cloned().unwrap_or_default() {
            let id = match row.get("id").and_then(Value::as_str) {
                Some(id) => id.to_string(),
                None => continue,
            };
            let text = row.get("text").map(plain).unwrap_or_default();
            if text.trim().is_empty() {
                continue;
            }
            hits.push(Hit {
                id,
                column: "text".to_string(),
                text,
                score: row.get("score").and_then(Value::as_f64).unwrap_or(0.0),
                bm25: row.get("score").and_then(Value::as_f64),
                vector: None,
                hits: 0,
                at: row.get("at").and_then(Value::as_str).and_then(at),
            });
        }
        Ok(hits)
    }
}

/// One row as a [`Rule`], or why it is not one.
fn rule_of(row: &Value) -> Result<Rule> {
    let id = row
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Store("it has no id".to_string()))?;
    let text = row
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Store(format!("rule {id} has no text")))?;
    Ok(Rule {
        id: id.to_string(),
        text: text.to_string(),
        at: row.get("at").and_then(Value::as_str).and_then(at),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rule_row_without_its_text_is_refused_by_name() {
        // The breakage this pins: a rule silently dropped from the read would
        // leave the prompt without a standing instruction and nothing in the
        // log saying so.
        let error = rule_of(&serde_json::json!({"id": "rule:abc"}))
            .expect_err("a rule with no text is malformed, not skipped");
        assert!(error.to_string().contains("rule:abc"), "{error}");
        let error = rule_of(&serde_json::json!({"text": "be kind"}))
            .expect_err("a rule with no id cannot be ordered or named");
        assert!(error.to_string().contains("no id"), "{error}");
    }

    #[test]
    fn a_rule_row_reads_back_with_its_made_time() {
        let rule = rule_of(&serde_json::json!({
            "id": "rule:abc",
            "text": "  be kind  ",
            "at": "2026-12-12T10:00:00Z",
        }))
        .expect("a whole rule");
        assert_eq!(rule.id, "rule:abc");
        // Verbatim: trimming is the prompt's, decided where the text is used.
        assert_eq!(rule.text, "  be kind  ");
        assert!(rule.at.is_some(), "the made time orders the rules");
    }
}
