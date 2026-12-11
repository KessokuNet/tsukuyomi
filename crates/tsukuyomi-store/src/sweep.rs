//! What a background pass has already read, and what has been written since.
//!
//! The extraction pass is not on the turn's path: it wakes every so often, asks for the entries
//! that appeared since its last look, and says how far it got. The mark is a row, because a
//! process that restarts often would otherwise never extract anything, and one that restarts
//! rarely would re-read the same transcript.
//!
//! Only the transcript is read: `entry` rows with text, user and assistant, in time order. Tool
//! traffic is the loop's working, not something anyone said.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::SurrealRunStore;

/// One line of a conversation, as a pass reads it.
#[derive(Debug, Clone, PartialEq)]
pub struct Said {
    /// The conversation it belongs to, as its key (`discord:#123`).
    pub conversation: String,
    /// `user` or `assistant`.
    pub role: String,
    /// What was said.
    pub text: String,
    /// When, to order one conversation's lines.
    pub at: DateTime<Utc>,
}

/// The high-water mark of a named pass.
#[derive(Debug, Clone)]
pub struct Sweep {
    store: SurrealRunStore,
}

impl Sweep {
    /// The marks in `store`'s database.
    pub fn new(store: SurrealRunStore) -> Self {
        Self { store }
    }

    /// Where `name` got to, or `None` for a pass that has never run.
    pub async fn watermark(&self, name: &str) -> Result<Option<DateTime<Utc>>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT at FROM {} LIMIT 1;",
                record("sweep", name)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("at"))
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc)))
    }

    /// Move `name`'s mark to `at`.
    pub async fn advance(&self, name: &str, at: DateTime<Utc>) -> Result<()> {
        self.store
            .execute(&format!(
                "UPSERT {} SET at = type::datetime({});",
                record("sweep", name)?,
                serde_json::json!(at.to_rfc3339_opts(SecondsFormat::Millis, true))
            ))
            .await?;
        Ok(())
    }

    /// The conversation's lines written after `since`, oldest first, at most `limit`.
    pub async fn since(&self, since: Option<DateTime<Utc>>, limit: usize) -> Result<Vec<Said>> {
        let since = since
            .map(|since| since.to_rfc3339_opts(SecondsFormat::Millis, true))
            .unwrap_or_else(|| "1970-01-01T00:00:00.000Z".to_string());
        let answer = self
            .store
            .execute(&format!(
                "SELECT conversation.key AS conversation, role, text, at FROM entry \
                 WHERE role INSIDE ['user', 'assistant'] AND text != NONE \
                   AND string::len(string::trim(text)) > 0 \
                   AND at > type::datetime({since}) \
                 ORDER BY at LIMIT {limit};",
                since = serde_json::json!(since)
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(said).collect())
            .unwrap_or_default())
    }
}

fn said(row: &Value) -> Option<Said> {
    Some(Said {
        conversation: row.get("conversation")?.as_str()?.to_string(),
        role: row.get("role")?.as_str()?.to_string(),
        text: row.get("text")?.as_str()?.to_string(),
        at: DateTime::parse_from_rfc3339(row.get("at")?.as_str()?)
            .ok()?
            .with_timezone(&Utc),
    })
}

/// `record` is `<table>:<key>`, refused unless it is exactly that: it is written into SQL
/// rather than bound.
fn record(table: &str, key: &str) -> Result<String> {
    let key_ok = !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !key_ok {
        return Err(Error::Store(format!("`{key}` is not a record key")));
    }
    Ok(format!("{table}:{key}"))
}
