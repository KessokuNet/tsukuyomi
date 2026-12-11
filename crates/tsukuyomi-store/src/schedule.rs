//! Timers and routines, as rows: what is armed, what has come due, and the wakes they made.
//!
//! A timer is a wake at a time; a routine is a timer that repeats. Both live in the database
//! rather than in the process, for the reason the loop is checkpointed: a restart must not
//! lose the reason to run, and a scheduler that kept its queue in memory would lose every
//! reminder the moment it died. The queue is a query — `state = 'armed' AND due_at <= now` —
//! so there is nothing to rebuild on start.
//!
//! Firing does not run anything. It writes a `wake` row, which is the same row a message that
//! mentions the bot produces, and marks the timer fired; the scheduler delivers pending wakes
//! to the hub and moves them `running` -> `done` as the turn ends. A wake left `running` by a
//! process that died is reset at start, which is safe because one process owns a bot.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result};

use crate::SurrealRunStore;

/// A timer that is armed, as `wake` lists it.
#[derive(Debug, Clone, PartialEq)]
pub struct Armed {
    /// `timer:<ulid>`.
    pub id: String,
    /// When it fires.
    pub due_at: Option<DateTime<Utc>>,
    /// What it will say.
    pub note: Option<String>,
}

/// What a routine is, as the tools list it.
#[derive(Debug, Clone, PartialEq)]
pub struct Routine {
    /// `routine:<ulid>`.
    pub id: String,
    /// Its name, unique.
    pub name: String,
    /// Where it wakes, as a conversation key.
    pub place: Option<String>,
    /// What the wake says.
    pub note: Option<String>,
    /// Its interval, when it repeats by one.
    pub every_ms: Option<i64>,
    /// When it fires next.
    pub next_at: Option<DateTime<Utc>>,
    /// Its cron expression, when it uses one.
    pub cron: Option<String>,
}

/// A wake waiting to be run, with the conversation it runs in.
#[derive(Debug, Clone, PartialEq)]
pub struct Pending {
    /// `wake:<ulid>`.
    pub id: String,
    /// The conversation key the turn runs in.
    pub place: String,
    /// What the model is shown.
    pub text: String,
    /// Why it was woken.
    pub reason: String,
}

/// The timetable in the bot's database.
#[derive(Debug, Clone)]
pub struct Schedule {
    store: SurrealRunStore,
}

impl Schedule {
    /// The timetable in `store`'s database.
    pub fn new(store: SurrealRunStore) -> Self {
        Self { store }
    }

    /// The conversation row for `key`, created when there is none.
    ///
    /// Two processes arming at once race here; the unique index on `key` settles it, and the
    /// loser reads the winner's row, as [`crate::TypedRunStore`] does.
    async fn conversation(&self, key: &str) -> Result<String> {
        if let Some(id) = self.find_conversation(key).await? {
            return Ok(id);
        }
        if let Err(error) = self
            .store
            .execute(&format!(
                "CREATE ONLY type::record('conversation', rand::ulid()) SET key = {} RETURN NONE;",
                json!(key)
            ))
            .await
        {
            // Someone may have made it between the look and the create; the read below is the
            // answer either way, and this only says why the create did not.
            tracing::debug!(%error, %key, "the conversation was not created here");
        }
        self.find_conversation(key)
            .await?
            .ok_or_else(|| Error::Store(format!("conversation `{key}` could not be created")))
    }

    async fn find_conversation(&self, key: &str) -> Result<Option<String>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id FROM conversation WHERE key = {} LIMIT 1;",
                json!(key)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    /// Arm a timer for `place` at `due`, saying `note`.
    ///
    /// `request_id` makes it idempotent, as pots does: arming the same id twice gives back the
    /// timer that exists rather than a second one, so a retried command does not double-arm.
    pub async fn arm(
        &self,
        place: &str,
        due: DateTime<Utc>,
        note: &str,
        request_id: Option<&str>,
    ) -> Result<String> {
        if let Some(request_id) = request_id
            && let Some(id) = self.timer_with(request_id).await?
        {
            return Ok(id);
        }
        let conversation = self.conversation(place).await?;
        let answer = self
            .store
            .execute(&format!(
                "CREATE type::record('timer', rand::ulid()) CONTENT {{ conversation: {conversation}, \
                 due_at: {due}, note: {note}, state: 'armed', set_by: 'agent', request_id: {request} \
                 }} RETURN VALUE <string> id;",
                due = instant(due),
                note = json!(note),
                request = optional(request_id),
            ))
            .await?;
        created(&answer).ok_or_else(|| Error::Store("the database armed no timer".into()))
    }

    async fn timer_with(&self, request_id: &str) -> Result<Option<String>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id FROM timer WHERE request_id = {} AND state = 'armed' LIMIT 1;",
                json!(request_id)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    /// Disarm a timer. Answers whether there was one armed.
    pub async fn cancel(&self, id: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "UPDATE {} SET state = 'cancelled' WHERE state = 'armed' RETURN BEFORE;",
                record(id)?
            ))
            .await?;
        Ok(answer.as_array().is_some_and(|rows| !rows.is_empty()))
    }

    /// The timers armed for `place`, soonest first.
    pub async fn armed(&self, place: &str) -> Result<Vec<Armed>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, due_at, note FROM timer \
                 WHERE state = 'armed' AND conversation.key = {} ORDER BY due_at;",
                json!(place)
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().map(armed).collect())
            .unwrap_or_default())
    }

    /// The timers that came due at or before `now`, soonest first.
    pub async fn due_timers(&self, now: DateTime<Utc>, limit: usize) -> Result<Vec<Pending>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> conversation AS conversation, \
                 conversation.key AS place, note FROM timer \
                 WHERE state = 'armed' AND due_at <= {now} ORDER BY due_at LIMIT {limit};",
                now = instant(now),
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(Pending {
                            id: row.get("id")?.as_str()?.to_string(),
                            place: row.get("place")?.as_str()?.to_string(),
                            text: row
                                .get("note")
                                .and_then(Value::as_str)
                                .unwrap_or("the timer came due")
                                .to_string(),
                            reason: "timer".to_string(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Write a wake waiting to run in `place`.
    ///
    /// `reason` and `trigger` are the schema's: why this turn is being run, and the row that
    /// caused it (a timer; NONE for a routine, which has no trigger type of its own).
    pub async fn wake(
        &self,
        place: &str,
        text: &str,
        reason: &str,
        trigger: Option<&str>,
    ) -> Result<String> {
        let conversation = self.conversation(place).await?;
        let trigger = match trigger {
            Some(trigger) => record(trigger)?,
            None => "NONE".to_string(),
        };
        let wake = self
            .store
            .execute(&format!(
                "CREATE type::record('wake', rand::ulid()) CONTENT {{ conversation: {conversation}, \
                 reason: {reason}, trigger: {trigger}, text: {text}, state: 'pending' \
                 }} RETURN VALUE <string> id;",
                reason = json!(reason),
                text = json!(text),
            ))
            .await?;
        created(&wake).ok_or_else(|| Error::Store("the database made no wake".into()))
    }

    /// Keep one firing of `routine`, with the wake it made.
    pub async fn routine_ran(&self, routine: &str, wake: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "CREATE type::record('routine_run', rand::ulid()) CONTENT {{ routine: {routine}, \
                 result: 'woke', wake: {wake}, ended_at: time::now() }} RETURN NONE;",
                routine = record(routine)?,
                wake = record(wake)?,
            ))
            .await?;
        Ok(())
    }

    /// Write the wake a firing made, and mark the timer fired.
    ///
    /// Two requests, because the query door answers with the last statement's result only: the
    /// wake is made first, so its id is the answer, and the timer then points at it.
    pub async fn fire(&self, timer: &str, place: &str, text: &str) -> Result<String> {
        let id = self.wake(place, text, "timer", Some(timer)).await?;
        self.store
            .execute(&format!(
                "UPDATE {} SET state = 'fired', fired_at = time::now(), wake = {} RETURN NONE;",
                record(timer)?,
                record(&id)?
            ))
            .await?;
        Ok(id)
    }

    /// The wakes waiting to run, oldest first.
    pub async fn pending(&self, limit: usize) -> Result<Vec<Pending>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> conversation AS conversation, \
                 conversation.key AS place, text, reason FROM wake \
                 WHERE state = 'pending' ORDER BY at LIMIT {limit};"
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(Pending {
                            id: row.get("id")?.as_str()?.to_string(),
                            place: row.get("place")?.as_str()?.to_string(),
                            text: row.get("text")?.as_str()?.to_string(),
                            reason: row
                                .get("reason")
                                .and_then(Value::as_str)
                                .unwrap_or("bus")
                                .to_string(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Take a wake for a turn, so the next scan does not hand it out again.
    pub async fn running(&self, wake: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "UPDATE {} SET state = 'running' RETURN NONE;",
                record(wake)?
            ))
            .await?;
        Ok(())
    }

    /// Record how a wake's turn ended: `done` when it answered, `skipped` when it chose not to.
    pub async fn finished(&self, wake: &str, answered: bool) -> Result<()> {
        let state = if answered { "done" } else { "skipped" };
        self.store
            .execute(&format!(
                "UPDATE {} SET state = '{state}', finished_at = time::now() RETURN NONE;",
                record(wake)?
            ))
            .await?;
        Ok(())
    }

    /// Put wakes a dead process left `running` back in the queue. Called once, at start.
    pub async fn requeue(&self) -> Result<usize> {
        let answer = self
            .store
            .execute("UPDATE wake SET state = 'pending' WHERE state = 'running' RETURN BEFORE;")
            .await?;
        Ok(answer.as_array().map_or(0, Vec::len))
    }

    /// Add or replace a routine by name.
    pub async fn set_routine(
        &self,
        name: &str,
        place: Option<&str>,
        every_ms: Option<i64>,
        cron: Option<&str>,
        note: Option<&str>,
        next_at: Option<DateTime<Utc>>,
    ) -> Result<String> {
        if every_ms.is_some() && cron.is_some() {
            return Err(Error::Store(
                "a routine repeats by interval or by cron, not both".into(),
            ));
        }
        let existing = self.routine_named(name).await?;
        let set = format!(
            "SET name = {name}, place = {place}, every_ms = {every}, cron = {cron}, \
             note = {note}, next_at = {next_at}",
            name = json!(name),
            place = optional(place),
            every = optional(every_ms),
            cron = optional(cron),
            note = optional(note),
            next_at = next_at.map_or_else(|| "NONE".to_string(), instant),
        );
        let answer = match existing {
            Some(id) => {
                self.store
                    .execute(&format!(
                        "UPDATE {} {set} RETURN VALUE <string> id;",
                        record(&id)?
                    ))
                    .await?
            }
            None => self
                .store
                .execute(&format!(
                    "CREATE type::record('routine', rand::ulid()) {set} RETURN VALUE <string> id;"
                ))
                .await?,
        };
        created(&answer).ok_or_else(|| Error::Store("the database kept no routine".into()))
    }

    async fn routine_named(&self, name: &str) -> Result<Option<String>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id FROM routine WHERE name = {} LIMIT 1;",
                json!(name)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    /// Remove a routine by name. Answers whether there was one.
    pub async fn remove_routine(&self, name: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "DELETE routine WHERE name = {} RETURN BEFORE;",
                json!(name)
            ))
            .await?;
        Ok(answer.as_array().is_some_and(|rows| !rows.is_empty()))
    }

    /// Every routine, by name.
    pub async fn routines(&self) -> Result<Vec<Routine>> {
        let answer = self
            .store
            .execute(
                "SELECT <string> id AS id, name, place, note, every_ms, next_at, cron \
                 FROM routine ORDER BY name;",
            )
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(routine).collect())
            .unwrap_or_default())
    }

    /// The routines that came due at or before `now`.
    pub async fn due_routines(&self, now: DateTime<Utc>, limit: usize) -> Result<Vec<Routine>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, name, place, note, every_ms, next_at, cron \
                 FROM routine WHERE next_at != NONE AND next_at <= {now} \
                 ORDER BY next_at LIMIT {limit};",
                now = instant(now)
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(routine).collect())
            .unwrap_or_default())
    }

    /// Move a routine's next firing on, and clear its failing flag.
    pub async fn advance_routine(&self, id: &str, next_at: Option<DateTime<Utc>>) -> Result<()> {
        let next = next_at.map_or_else(|| "NONE".to_string(), instant);
        self.store
            .execute(&format!(
                "UPDATE {} SET next_at = {next}, failing = false RETURN NONE;",
                record(id)?
            ))
            .await?;
        Ok(())
    }
}

/// `record` is `<table>:<key>`: refused unless it is exactly that, since it is written into
/// SQL rather than bound.
fn record(id: &str) -> Result<String> {
    let (table, key) = id
        .split_once(':')
        .ok_or_else(|| Error::Store(format!("`{id}` is not a record id")))?;
    let valid = |part: &str| {
        !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    };
    let key_ok = !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !valid(table) || !key_ok {
        return Err(Error::Store(format!("`{id}` is not a record id")));
    }
    Ok(format!("{table}:{key}"))
}

/// The id a `CREATE … RETURN VALUE <string> id` answered.
///
/// `RETURN VALUE` wraps what it returns in an array, so the id is the first element; a plain
/// `RETURN` would put it under `id`. Both are read here so the query may be written either way.
fn created(value: &Value) -> Option<String> {
    match value {
        Value::String(id) => Some(id.clone()),
        Value::Array(rows) => rows.first().and_then(|row| match row {
            Value::String(id) => Some(id.clone()),
            other => other.get("id").and_then(Value::as_str).map(str::to_string),
        }),
        other => other.get("id").and_then(Value::as_str).map(str::to_string),
    }
}

/// An optional value as SurrealQL wants it: `NONE`, not JSON `null`, which a field typed
/// `option<...>` refuses.
fn optional<T: serde::Serialize>(value: Option<T>) -> String {
    value.map_or_else(|| "NONE".to_string(), |value| json!(value).to_string())
}

/// A datetime as SurrealQL understands it.
fn instant(at: DateTime<Utc>) -> String {
    format!(
        "type::datetime({})",
        json!(at.to_rfc3339_opts(SecondsFormat::Millis, true))
    )
}

fn armed(row: &Value) -> Armed {
    Armed {
        id: row
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        due_at: row
            .get("due_at")
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc)),
        note: row.get("note").and_then(Value::as_str).map(str::to_string),
    }
}

fn routine(row: &Value) -> Option<Routine> {
    Some(Routine {
        id: row.get("id")?.as_str()?.to_string(),
        name: row.get("name")?.as_str()?.to_string(),
        place: row.get("place").and_then(Value::as_str).map(str::to_string),
        note: row.get("note").and_then(Value::as_str).map(str::to_string),
        every_ms: row.get("every_ms").and_then(Value::as_i64),
        next_at: row
            .get("next_at")
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc)),
        cron: row.get("cron").and_then(Value::as_str).map(str::to_string),
    })
}
