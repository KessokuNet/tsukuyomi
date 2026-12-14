//! Arrivals the judge declined, held as rows (database/schema/0016_arrival.surql).
//!
//! A declined batch runs no turn; its messages lead the next batch that does.
//! In process memory a restart lost them; as rows they survive one. The key
//! is the verdict table's shape: `arrival:[conversation, message_id]` when
//! the platform gave an id (a redelivery upserts the same row), else a fresh
//! ULID — no dedupe across restarts without a platform id, but the arrival
//! itself still survives.
//!
//! Rows are deleted by the turn that consumed them, after that turn's save
//! succeeds. The cap is enforced here, oldest first, on every hold.

use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::memory::{Memories, reason};

/// One held arrival, as the gate declined it.
#[derive(Debug, Clone, PartialEq)]
pub struct Held {
    /// `arrival:<key>`. Empty until first held or read back.
    pub id: String,
    /// The record key the row stands under: `[conversation, message_id]`,
    /// or the ULID minted for a no-id arrival. `release_arrivals` takes
    /// these. `None` means "not held yet" — `hold_arrivals` mints one.
    pub key: Option<Value>,
    /// The platform's id for it, when it has one.
    pub message_id: Option<String>,
    /// Who sent it, as an address. `None` for the bot's own.
    pub person: Option<String>,
    /// What the turn is told, verbatim.
    pub text: String,
    /// Whether it was meant for the bot.
    pub addressed: bool,
}

impl Held {
    /// A declined arrival that has never been held.
    pub fn new(
        message_id: Option<String>,
        person: Option<String>,
        text: String,
        addressed: bool,
    ) -> Self {
        Self {
            id: String::new(),
            key: None,
            message_id,
            person,
            text,
            addressed,
        }
    }
}

impl Memories {
    /// Hold `arrivals` for `conversation`, keeping at most `keep` newest
    /// rows for that conversation.
    ///
    /// Upserted by key, so a redelivery refreshes the same row instead of
    /// duplicating it; the prune runs in the same request, oldest first.
    pub async fn hold_arrivals(
        &self,
        conversation: &str,
        arrivals: &[Held],
        keep: usize,
    ) -> Result<()> {
        if arrivals.is_empty() {
            return Ok(());
        }
        // One `at` per row, strictly increasing by batch position: rows
        // held in a single statement would otherwise share one
        // `time::now()` instant, and both the read order and the prune's
        // keep-newest below would tie-break arbitrarily on id. A keyed
        // row's id says nothing about when it arrived; this does.
        let base = chrono::Utc::now();
        let rows: Vec<Value> = arrivals
            .iter()
            .enumerate()
            .map(|(seq, arrival)| {
                // Option fields are omitted, not nulled: over the HTTP /sql
                // wire a JSON null is NULL, not SurrealQL's NONE, and an
                // `option<string>` field refuses it. CONTENT replaces the
                // row, so omitting is writing NONE.
                let at = base + chrono::TimeDelta::milliseconds(seq as i64);
                let mut row = serde_json::json!({
                    "key": arrival
                        .key
                        .clone()
                        .unwrap_or_else(|| arrival_key(conversation, arrival.message_id.as_deref())),
                    "context": conversation,
                    "text": arrival.text,
                    "addressed": arrival.addressed,
                    "at": at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                });
                if let Some(message_id) = &arrival.message_id {
                    row["message_id"] = Value::String(message_id.clone());
                }
                if let Some(person) = &arrival.person {
                    row["person"] = Value::String(person.clone());
                }
                row
            })
            .collect();
        let rows = serde_json::to_string(&rows).expect("rows are JSON");
        let query = format!(
            "FOR $r IN {rows} {{ \
               UPSERT type::record('arrival', $r.key) CONTENT {{ \
                 context: $r.context, message_id: $r.message_id, person: $r.person, \
                 text: $r.text, addressed: $r.addressed, at: <datetime> $r.at \
               }}; \
             }}; \
             DELETE arrival WHERE context = $c AND id NOT IN \
               (SELECT VALUE id FROM arrival WHERE context = $c ORDER BY at DESC, id DESC LIMIT {keep});"
        );
        let answers = self
            .sql(&query, &[("c".into(), Value::String(conversation.into()))])
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the arrivals were not held: {}",
                reason(failed)
            )));
        }
        Ok(())
    }

    /// The arrivals held for `conversation`, oldest first.
    pub async fn held_arrivals(&self, conversation: &str) -> Result<Vec<Held>> {
        let answers = self
            .sql(
                "SELECT <string> id AS id, message_id, person, text, addressed \
                 FROM arrival WHERE context = $c ORDER BY at, id;",
                &[("c".into(), Value::String(conversation.into()))],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the held arrivals were not read: {}",
                reason(answer)
            )));
        }
        // A row missing its id or text is malformed (0016 requires both):
        // name it and refuse, rather than silently dropping it — a dropped
        // row is never released and never read, which is a lost arrival
        // wearing a successful read's clothes.
        let mut held = Vec::new();
        for (index, row) in answer
            .result
            .as_array()
            .map(|rows| rows.iter().collect::<Vec<_>>())
            .unwrap_or_default()
            .into_iter()
            .enumerate()
        {
            let id = row.get("id").and_then(Value::as_str).ok_or_else(|| {
                Error::Store(format!("a held arrival row has no id: {row}"))
            })?;
            let text = row.get("text").and_then(Value::as_str).ok_or_else(|| {
                Error::Store(format!("held arrival {id} (row {index}) has no text: {row}"))
            })?;
            let message_id = row
                .get("message_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            held.push(Held {
                key: key_of(conversation, id, message_id.as_deref()),
                id: id.to_string(),
                message_id,
                person: row
                    .get("person")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                text: text.to_string(),
                addressed: row
                    .get("addressed")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            });
        }
        Ok(held)
    }

    /// The newest stored arrival id of each conversation whose key starts
    /// with `prefix`, one per table that keeps arrivals.
    ///
    /// Two tables keep a platform arrival's id beside its conversation: the
    /// ingress record (`ingress`, 0019 — every arrival: written by the bus
    /// consumer when the bus carries them, or in-process by the direct wire
    /// under `db_poll`) and the held declined arrivals (`arrival`, 0016).
    /// The newest row of each, per conversation, is what a platform
    /// restarting after downtime resumes from: everything that came after
    /// the newest stored id is what it missed while it was down. A `failed`
    /// ingress row never sets that cursor — it stays behind it, so a
    /// restart's backfill retries it (a re-record resets it to `received`).
    /// The `arrival` table has no state column and is read as it stands. A
    /// conversation can stand in both tables (a declined arrival ingress
    /// also recorded), so a conversation may answer twice — ids from
    /// different tables order by the platform's own rule, not by row time,
    /// and choosing between them is the caller's. Ordered `at` DESC within
    /// a table, so the first row seen for a conversation is its newest
    /// there.
    pub async fn newest_arrivals(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let mut newest = Vec::new();
        for table in ["ingress", "arrival"] {
            // Only the ingress query filters: `arrival` has no state column.
            let state_filter = if table == "ingress" {
                "AND state != 'failed' "
            } else {
                ""
            };
            let query = format!(
                "SELECT context, message_id FROM {table} \
                 WHERE string::starts_with(context, $p) \
                 AND message_id IS NOT NONE {state_filter}ORDER BY at DESC;"
            );
            let answers = self
                .sql(&query, &[("p".into(), Value::String(prefix.to_string()))])
                .await?;
            let answer = answers
                .last()
                .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
            if !answer.ok() {
                return Err(Error::Tool(format!(
                    "the newest arrivals were not read from {table}: {}",
                    reason(answer)
                )));
            }
            let mut seen = std::collections::HashSet::new();
            for row in answer
                .result
                .as_array()
                .map(|rows| rows.iter())
                .into_iter()
                .flatten()
            {
                let (Some(context), Some(message_id)) = (
                    row.get("context").and_then(Value::as_str),
                    row.get("message_id").and_then(Value::as_str),
                ) else {
                    continue;
                };
                if seen.insert(context.to_string()) {
                    newest.push((context.to_string(), message_id.to_string()));
                }
            }
        }
        Ok(newest)
    }

    /// Release the held arrivals `keys` stand for: the turn that read them
    /// has saved, so they stand down. Keys are the values `hold_arrivals`
    /// used — `[conversation, message_id]` pairs, or the ULID a no-id
    /// arrival was minted with. Deleting an absent key is fine.
    pub async fn release_arrivals(&self, keys: &[Value]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let answers = self
            .sql(
                "FOR $k IN $keys { DELETE type::record('arrival', $k); };",
                &[("keys".into(), Value::Array(keys.to_vec()))],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the held arrivals were not released: {}",
                reason(failed)
            )));
        }
        Ok(())
    }
}

/// The key a held row stands under, rebuilt from what a read returned: the
/// durable pair when the platform named it, else the ULID the id string
/// carries after `arrival:`.
fn key_of(conversation: &str, id: &str, message_id: Option<&str>) -> Option<Value> {
    match message_id {
        Some(mid) => Some(serde_json::json!([conversation, mid])),
        None => id
            .strip_prefix("arrival:")
            .map(|key| Value::String(key.trim_matches(['`', '⟨', '⟩']).to_string())),
    }
}

/// The record key for one held arrival, as a value: `[conversation,
/// message_id]` when the platform named it, else a fresh ULID string.
///
/// The store mints ULIDs with `ulid()` once nothing needs them before the
/// write; here the key is needed before the write (the row is the dedupe),
/// so a no-id arrival gets one minted here.
pub fn arrival_key(conversation: &str, message_id: Option<&str>) -> Value {
    match message_id {
        Some(id) => serde_json::json!([conversation, id]),
        None => Value::String(ulid::Ulid::new().to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_with_a_platform_id_is_the_durable_pair() {
        assert_eq!(
            arrival_key("discord:#123", Some("998877")),
            serde_json::json!(["discord:#123", "998877"])
        );
    }

    #[test]
    fn a_key_without_one_is_a_ulid() {
        let key = arrival_key("discord:#123", None);
        let key = key.as_str().expect("a ulid string key");
        assert_eq!(key.len(), 26, "{key}");
        assert!(key.chars().all(|c| c.is_ascii_alphanumeric()), "{key}");
    }

    #[test]
    fn a_read_back_ulid_key_round_trips() {
        assert_eq!(
            key_of("discord:#123", "arrival:01JABCDEFGHIJKLMNOPQRSTUV", None),
            Some(Value::String("01JABCDEFGHIJKLMNOPQRSTUV".to_string()))
        );
    }
}
