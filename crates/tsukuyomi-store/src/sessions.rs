//! The OpenAI session surface, as rows (database/schema/0018_sessions.surql):
//! client-created conversations and the responses that continue them.
//!
//! The transcript itself stays in `entry`; these tables are the client's
//! handles onto it — `previous_response_id` resolves through
//! `openai_response` across restarts, and `GET /v1/conversations/<id>` reads
//! its row. Chat Completions turns are not recorded: stateless by contract.

use chrono::{DateTime, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::memory::{Memories, reason};

/// One client-created conversation, as the API hands it back.
#[derive(Debug, Clone, PartialEq)]
pub struct Session {
    /// `conv_<ulid>`.
    pub id: String,
    /// The wire key its turns run under.
    pub wire_key: String,
    /// The metadata it was created with.
    pub metadata: Value,
    /// When it was created.
    pub created_at: Option<DateTime<Utc>>,
}

/// One Responses turn, as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredResponse {
    /// `resp_<ulid>`.
    pub id: String,
    /// The wire key it ran under.
    pub conversation: String,
    /// The created conversation it belongs to, when it has one.
    pub session: Option<String>,
    /// The response it continued, when it continued one.
    pub previous: Option<String>,
    /// `in_progress`, `completed` or `failed`.
    pub status: String,
    /// The model it ran on.
    pub model: String,
    /// The wire output items it produced.
    pub output: Value,
    /// When it was begun.
    pub created_at: Option<DateTime<Utc>>,
}

impl Memories {
    /// Create a conversation under `id` (`conv_…`, minted by the caller so
    /// the wire key derives from it), pointing at `wire_key`, keeping the
    /// client's `metadata`. Answers the row as stored.
    pub async fn create_session(
        &self,
        id: &str,
        wire_key: &str,
        metadata: Value,
    ) -> Result<Session> {
        let answers = self
            .sql(
                "CREATE type::record('openai_conversation', $id) CONTENT { \
                   wire_key: $wire, metadata: $meta \
                 } RETURN AFTER;",
                &[
                    ("id".into(), Value::String(id.to_string())),
                    ("wire".into(), Value::String(wire_key.into())),
                    ("meta".into(), metadata),
                ],
            )
            .await?;
        let row = created_row(&answers)
            .ok_or_else(|| Error::Store("the database kept the conversation but said nothing".into()))?;
        Ok(session_of(id, row))
    }

    /// The conversation `id` (`conv_…`), when there is one.
    pub async fn session(&self, id: &str) -> Result<Option<Session>> {
        let answers = self
            .sql(
                "SELECT wire_key, metadata, <string> created_at AS created_at \
                 FROM type::record('openai_conversation', $id);",
                &[("id".into(), Value::String(id.into()))],
            )
            .await?;
        Ok(answers
            .last()
            .and_then(|answer| answer.result.as_array())
            .and_then(|rows| rows.first())
            .map(|row| session_of(id, row)))
    }

    /// Delete conversation `id` and its response rows, in one request.
    /// Answers whether it was there.
    pub async fn delete_session(&self, id: &str) -> Result<bool> {
        let answers = self
            .sql(
                "BEGIN TRANSACTION; \
                 LET $was = record::exists(type::record('openai_conversation', $id)); \
                 DELETE openai_response WHERE session = type::record('openai_conversation', $id); \
                 DELETE type::record('openai_conversation', $id); \
                 RETURN $was; COMMIT TRANSACTION;",
                &[("id".into(), Value::String(id.into()))],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the conversation was not deleted: {}",
                reason(failed)
            )));
        }
        Ok(answers.last().and_then(|answer| answer.result.as_bool()) == Some(true))
    }

    /// Record a Responses turn as `in_progress`, under its minted `resp_…` id.
    pub async fn begin_response(
        &self,
        id: &str,
        wire_key: &str,
        session: Option<&str>,
        previous: Option<&str>,
        model: &str,
    ) -> Result<()> {
        let mut vars = vec![
            ("id".into(), Value::String(id.into())),
            ("wire".into(), Value::String(wire_key.into())),
            ("model".into(), Value::String(model.into())),
        ];
        let (session_expr, previous_expr) = match (session, previous) {
            (Some(s), Some(p)) => {
                vars.push(("conv".into(), Value::String(s.into())));
                vars.push(("previous".into(), Value::String(p.into())));
                ("type::record('openai_conversation', $conv)", "$previous")
            }
            (Some(s), None) => {
                vars.push(("conv".into(), Value::String(s.into())));
                ("type::record('openai_conversation', $conv)", "NONE")
            }
            (None, Some(p)) => {
                vars.push(("previous".into(), Value::String(p.into())));
                ("NONE", "$previous")
            }
            (None, None) => ("NONE", "NONE"),
        };
        let query = format!(
            "CREATE type::record('openai_response', $id) CONTENT {{ \
               conversation: $wire, session: {session_expr}, previous: {previous_expr}, \
               status: 'in_progress', model: $model \
             }} RETURN NONE;"
        );
        let answers = self.sql(&query, &vars).await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the response was not begun: {}",
                reason(failed)
            )));
        }
        Ok(())
    }

    /// Settle response `id`: status and its wire output items, of one piece.
    pub async fn settle_response(&self, id: &str, status: &str, output: Value) -> Result<()> {
        let answers = self
            .sql(
                "UPDATE type::record('openai_response', $id) SET status = $status, \
                 output = $output, completed_at = time::now() RETURN NONE;",
                &[
                    ("id".into(), Value::String(id.into())),
                    ("status".into(), Value::String(status.into())),
                    ("output".into(), output),
                ],
            )
            .await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Tool(format!(
                "the response's end was not kept: {}",
                reason(failed)
            )));
        }
        Ok(())
    }

    /// The response `id` (`resp_…`), when there is one.
    pub async fn response(&self, id: &str) -> Result<Option<StoredResponse>> {
        let answers = self
            .sql(
                "SELECT conversation, <string> session AS session, previous, status, model, output, <string> created_at AS created_at \
                 FROM type::record('openai_response', $id);",
                &[("id".into(), Value::String(id.into()))],
            )
            .await?;
        Ok(answers
            .last()
            .and_then(|answer| answer.result.as_array())
            .and_then(|rows| rows.first())
            .map(|row| StoredResponse {
                id: id.to_string(),
                conversation: row.get("conversation").and_then(Value::as_str).unwrap_or_default().to_string(),
                session: row.get("session").and_then(Value::as_str).map(str::to_string),
                previous: row.get("previous").and_then(Value::as_str).map(str::to_string),
                status: row.get("status").and_then(Value::as_str).unwrap_or("in_progress").to_string(),
                model: row.get("model").and_then(Value::as_str).unwrap_or_default().to_string(),
                output: row.get("output").cloned().unwrap_or(Value::Array(vec![])),
                created_at: row
                    .get("created_at")
                    .and_then(Value::as_str)
                    .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
                    .map(|at| at.with_timezone(&Utc)),
            }))
    }

    /// The responses that ran under `wire_key`, oldest first.
    pub async fn responses_of(&self, wire_key: &str) -> Result<Vec<StoredResponse>> {
        let answers = self
            .sql(
                "SELECT <string> id AS id, conversation, <string> session AS session, previous, status, model, output, <string> created_at AS created_at \
                 FROM openai_response WHERE conversation = $wire ORDER BY created_at;",
                &[("wire".into(), Value::String(wire_key.into()))],
            )
            .await?;
        let answer = answers
            .last()
            .ok_or_else(|| Error::Tool("the store answered nothing".into()))?;
        if !answer.ok() {
            return Err(Error::Tool(format!(
                "the conversation's responses were not read: {}",
                reason(answer)
            )));
        }
        Ok(answer
            .result
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(StoredResponse {
                            id: row.get("id")?.as_str()?.to_string(),
                            conversation: row.get("conversation")?.as_str()?.to_string(),
                            session: row.get("session").and_then(Value::as_str).map(str::to_string),
                            previous: row.get("previous").and_then(Value::as_str).map(str::to_string),
                            status: row.get("status")?.as_str()?.to_string(),
                            model: row.get("model")?.as_str()?.to_string(),
                            output: row.get("output").cloned().unwrap_or(Value::Array(vec![])),
                            created_at: row
                                .get("created_at")
                                .and_then(Value::as_str)
                                .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
                                .map(|at| at.with_timezone(&Utc)),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Delete response `id`. Answers whether it was there.
    pub async fn delete_response(&self, id: &str) -> Result<bool> {
        let answers = self
            .sql(
                "LET $was = record::exists(type::record('openai_response', $id)); \
                 DELETE type::record('openai_response', $id); RETURN $was;",
                &[("id".into(), Value::String(id.into()))],
            )
            .await?;
        Ok(answers.last().and_then(|answer| answer.result.as_bool()) == Some(true))
    }
}

fn session_of(id: &str, row: &Value) -> Session {
    Session {
        id: id.to_string(),
        wire_key: row.get("wire_key").and_then(Value::as_str).unwrap_or_default().to_string(),
        metadata: row.get("metadata").cloned().unwrap_or(Value::Object(Default::default())),
        created_at: row
            .get("created_at")
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc)),
    }
}

/// The first created row in `answers`, when the store answered with one.
fn created_row(answers: &[crate::StatementResult]) -> Option<&Value> {
    answers.iter().find_map(|answer| {
        answer
            .result
            .as_array()
            .and_then(|rows| rows.first())
            .filter(|_| answer.ok())
    })
}

/// A response's status word for the wire, as stored.
pub fn status_word(status: &str) -> &str {
    match status {
        "completed" | "failed" | "in_progress" => status,
        _ => "in_progress",
    }
}
