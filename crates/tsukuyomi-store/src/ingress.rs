//! Every arrival, recorded before it is acked on the bus
//! (database/schema/0019_ingress.surql).
//!
//! The bus is the ingress path (parity decisions 3, 4 and 9): an arrival is
//! published to JetStream first, the harness consumes it ack-waiting, and
//! this row is written before the ack — so a crash redelivers instead of
//! losing. The permanent dedupe belongs here, in the database, never in the
//! queue: JetStream's own `Nats-Msg-Id` window is seconds, the key below is
//! forever. One row per (conversation, message_id), keyed like the verdict
//! (0009) and held-arrival (0016) tables — a redelivery upserts the same
//! row. An arrival with no platform id is keyed by a fresh ULID: it cannot
//! dedupe across a restart, but its row still stands, and the consumer
//! settles it once per delivery.
//!
//! `state` is the settle the ack means: `received` (written, not yet handed
//! to the hub), `settled` (the gate decided, or the turn it woke has
//! finished), `failed` (handed over and the turn failed — the row stands as
//! the record, and the bus copy is nacked for redelivery, which the key
//! dedupes). A row still `received` at startup was interrupted
//! mid-hand-over: unsettled work, never done.

use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::arrival::arrival_key;
use crate::memory::{Memories, reason};

/// One arrival as the bus consumer took it: the durable record, and the
/// state its ack is waiting on.
#[derive(Debug, Clone, PartialEq)]
pub struct Received {
    /// `ingress:<key>`. Empty until first recorded or read back.
    pub id: String,
    /// The record key the row stands under: `[conversation, message_id]`,
    /// or the ULID minted for a no-id arrival. `settle_ingress` takes
    /// these. `None` means "not recorded yet" — `record_ingress` mints one.
    pub key: Option<Value>,
    /// The platform's id for it, when it has one.
    pub message_id: Option<String>,
    /// Who sent it, as an address. `None` for the bot's own.
    pub person: Option<String>,
    /// What the turn is told, verbatim.
    pub text: String,
    /// Whether it was meant for the bot.
    pub addressed: bool,
    /// `received`, `settled` or `failed`.
    pub state: String,
}

impl Received {
    /// An arrival that has never been recorded.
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
            state: "received".to_string(),
        }
    }

    /// Whether this row has already settled: a redelivery of a settled
    /// arrival is acked without handing anything over again.
    pub fn settled(&self) -> bool {
        self.state == "settled"
    }
}

impl Memories {
    /// Record one arrival for `conversation` before its bus ack, and answer
    /// the row as it now stands.
    ///
    /// Upserted by key, so a redelivery refreshes the same row instead of
    /// duplicating it. A row already `settled` keeps its settle — recording
    /// again never un-settles what finished, and its `finished_at` stands.
    /// A row `failed` from an earlier hand-over goes back to `received`
    /// under the redelivery that is about to retry it. The answer carries
    /// the key to settle by and whether the row had already settled.
    pub async fn record_ingress(
        &self,
        conversation: &str,
        arrival: &Received,
    ) -> Result<Received> {
        let key = arrival
            .key
            .clone()
            .unwrap_or_else(|| arrival_key(conversation, arrival.message_id.as_deref()));
        // Read first, then branch: a row already `settled` answers as it
        // stands and is never rewritten — its settle and finished_at both
        // stand. Anything else (absent, `received`, `failed`) is upserted
        // to `received` for this delivery: a redelivery retrying a failed
        // hand-over, or a first sighting. One consumer per bot makes the
        // obvious race (two deliveries of one key at once) a non-event in
        // practice; had it happened, both would write the same row.
        if let Some(standing) = self.read_ingress(&key).await? {
            if standing.state == "settled" {
                return Ok(standing);
            }
        }
        // Option fields are omitted, not nulled: over the HTTP /sql wire a
        // JSON null is NULL, not SurrealQL's NONE, and an `option<string>`
        // field refuses it. The row JSON carries them only when present;
        // CONTENT (upsert) replaces the row, so omitting is writing NONE.
        let mut row = serde_json::json!({
            "context": conversation,
            "text": arrival.text,
            "addressed": arrival.addressed,
            "state": "received",
        });
        if let Some(message_id) = &arrival.message_id {
            row["message_id"] = Value::String(message_id.clone());
        }
        if let Some(person) = &arrival.person {
            row["person"] = Value::String(person.clone());
        }
        let row = serde_json::to_string(&row).expect("a row is JSON");
        // Fields are enumerated like arrival.rs: the JSON carries `key`
        // only so the record can be addressed; under SCHEMAFULL a `key`
        // column would refuse every write — the key is the record's id,
        // never a field beside it.
        let answers = self
            .sql(
                &format!(
                    "UPSERT type::record('ingress', $key) CONTENT {{ \
                       context: $r.context, message_id: $r.message_id, \
                       person: $r.person, text: $r.text, \
                       addressed: $r.addressed, state: 'received', \
                       at: time::now() \
                     }} RETURN NONE;"
                ),
                &[("key".into(), key.clone()), ("r".into(), serde_json::from_str::<Value>(&row).expect("rows are JSON"))],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the arrival was not recorded: {}",
                reason(failed)
            )));
        }
        self.read_ingress(&key)
            .await?
            .ok_or_else(|| Error::Store("the recorded arrival could not be read back".into()))
    }

    /// The row standing for (`conversation`, `message_id`), if it stands.
    /// Read-only: unlike `record_ingress` it never upserts, so observing a
    /// row's state cannot change it.
    pub async fn ingress_row(
        &self,
        conversation: &str,
        message_id: &str,
    ) -> Result<Option<Received>> {
        let key = serde_json::json!([conversation, message_id]);
        self.read_ingress(&key).await
    }

    /// The row `key` stands for, if it stands.
    async fn read_ingress(&self, key: &Value) -> Result<Option<Received>> {
        let answers = self
            .sql(
                "SELECT <string> id AS id, context, message_id, person, text, \
                 addressed, state FROM ingress \
                 WHERE id = type::record('ingress', $key);",
                &[("key".into(), key.clone())],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the recorded arrival was not read: {}",
                reason(answer)
            )));
        }
        let rows = answer.result.as_array().cloned().unwrap_or_default();
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let id = row.get("id").and_then(Value::as_str).ok_or_else(|| {
            Error::Store(format!("a recorded ingress row has no id: {row}"))
        })?;
        let text = row.get("text").and_then(Value::as_str).ok_or_else(|| {
            Error::Store(format!("ingress row {id} has no text: {row}"))
        })?;
        Ok(Some(Received {
            id: id.to_string(),
            key: Some(key.clone()),
            message_id: row.get("message_id").and_then(Value::as_str).map(str::to_string),
            person: row.get("person").and_then(Value::as_str).map(str::to_string),
            text: text.to_string(),
            addressed: row.get("addressed").and_then(Value::as_bool).unwrap_or(false),
            state: row
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        }))
    }

    /// Settle `keys` as `state` (`settled` or `failed`): the gate decided,
    /// the turn finished, or the hand-over failed — the settle the bus ack
    /// means. Only a `received` row settles; an absent key is fine, and an
    /// already-settled row keeps its settle.
    pub async fn settle_ingress(&self, keys: &[Value], state: &str) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let answers = self
            .sql(
                "FOR $k IN $keys { \
                   UPDATE type::record('ingress', $k) \
                   SET state = $state, finished_at = time::now() \
                   WHERE state = 'received' RETURN NONE; \
                 };",
                &[("keys".into(), Value::Array(keys.to_vec())), ("state".into(), Value::String(state.into()))],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the arrivals were not settled: {}",
                reason(failed)
            )));
        }
        Ok(())
    }
}

