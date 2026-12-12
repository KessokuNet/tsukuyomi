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
    /// True while its last firing failed: the same complaint is not repeated until one works.
    pub failing: bool,
    /// Its cron expression, when it uses one.
    pub cron: Option<String>,
    /// The IANA zone its cron fires by wall clock in (0015); `None` is this
    /// machine's zone, resolved when the next firing is computed.
    pub tz: Option<String>,
}

/// How a routine repeats, as [`Schedule::set_routine`] takes it: either an
/// interval or a cron expression in a zone, never both, plus where it wakes
/// and what it says.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutineSchedule {
    /// The routine's name; unique. Setting a name again replaces it.
    pub name: String,
    /// Where it wakes, as a conversation key. `None` wakes nobody yet.
    pub place: Option<String>,
    /// Its interval in milliseconds, when it repeats by one.
    pub every_ms: Option<i64>,
    /// Its cron expression, when it repeats by one.
    pub cron: Option<String>,
    /// The IANA zone its cron fires by wall clock in; `None` is this
    /// machine's zone.
    pub tz: Option<String>,
    /// What the wake says.
    pub note: Option<String>,
    /// When it fires next. `None` stops it until set again.
    pub next_at: Option<DateTime<Utc>>,
}

/// What arming a timer found: a new one, or the one this request id already named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arm {
    /// Its id, `timer:<ulid>`.
    pub id: String,
    /// `armed`, `fired` or `cancelled`.
    pub state: String,
    /// Whether this call armed it. A re-found timer that is still `armed` is not fresh: the
    /// state says what became of it, this says who made it.
    pub fresh: bool,
}

impl Arm {
    /// Whether this call armed it, rather than finding an earlier one.
    pub fn is_fresh(&self) -> bool {
        self.fresh
    }
}

/// How a wake's turn ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The turn said something.
    Answered,
    /// The turn chose to say nothing, which is a decision, not a failure.
    Silent,
    /// The turn could not run: no context, or a turn that failed.
    Failed,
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
    /// The id is the reservation for ever — the unique index over it does not care about state,
    /// and a retried command after the timer fired must not become a second reminder.
    pub async fn arm(
        &self,
        place: &str,
        due: DateTime<Utc>,
        note: &str,
        request_id: Option<&str>,
    ) -> Result<Arm> {
        if let Some(request_id) = request_id
            && let Some((id, state)) = self.timer_with(request_id).await?
        {
            return Ok(Arm {
                id,
                state,
                fresh: false,
            });
        }
        let conversation = self.conversation(place).await?;
        let answer = self
            .store
            .execute(&format!(
                "CREATE type::record('timer', rand::ulid()) CONTENT {{ conversation: {conversation}, \
                 due_at: {due}, note: {note}, state: 'armed', set_by: 'agent', request_id: {request} \
                 }} RETURN VALUE <string> id;",
                due = instant(due),
                note = optional((!note.trim().is_empty()).then_some(note)),
                request = optional(request_id),
            ))
            .await?;
        let id = created(&answer)
            .ok_or_else(|| Error::Store("the database armed no timer".into()))?;
        Ok(Arm {
            id,
            state: "armed".to_string(),
            fresh: true,
        })
    }

    /// The timer some caller's id already names, whatever state it is in.
    async fn timer_with(&self, request_id: &str) -> Result<Option<(String, String)>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, state FROM timer WHERE request_id = {} LIMIT 1;",
                json!(request_id)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| {
                Some((
                    row.get("id")?.as_str()?.to_string(),
                    row.get("state")?.as_str()?.to_string(),
                ))
            }))
    }

    /// Disarm a timer. Answers whether there was one armed.
    ///
    /// `request_id` stays: the id reserved a timer when it was armed, and it keeps reserving
    /// it after it is cancelled, so a retried command finds this timer rather than arming a
    /// second one.
    pub async fn cancel(&self, id: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "UPDATE {} SET state = 'cancelled' WHERE state = 'armed' RETURN BEFORE;",
                record_in("timer", id)?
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
        let rows = answer.as_array().cloned().unwrap_or_default();
        // A timer whose conversation row is gone cannot run, and would sort first for ever.
        // It is failed here, once, rather than skipped every tick.
        let lost: Vec<Value> = rows
            .iter()
            .filter(|row| row.get("place").and_then(Value::as_str).is_none())
            .filter_map(|row| row.get("id").cloned())
            .collect();
        if !lost.is_empty() {
            tracing::warn!(timers = lost.len(), "timers with no conversation were failed");
            let _ = self
                .store
                .execute(&format!(
                    "UPDATE timer SET state = 'failed' WHERE id IN {} RETURN NONE;",
                    Value::Array(lost)
                ))
                .await;
        }
        Ok(rows
            .iter()
            .filter_map(|row| {
                Some(Pending {
                    id: row.get("id")?.as_str()?.to_string(),
                    place: row.get("place")?.as_str()?.to_string(),
                    text: row
                        .get("note")
                        .and_then(Value::as_str)
                        .filter(|note| !note.trim().is_empty())
                        .unwrap_or("the timer came due")
                        .to_string(),
                    reason: "timer".to_string(),
                })
            })
            .collect())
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

    /// Write the wake a firing made, and mark the timer fired — of one piece.
    ///
    /// One request, and the endpoint runs a request as one transaction, so a tick that fails
    /// half way leaves neither a wake without a fired timer (which would fire again next
    /// second) nor a fired timer without its wake. `request_id` goes with it: the unique index
    /// over that field does not care about state, so the id stays with the timer it named.
    pub async fn fire(&self, timer: &str, place: &str, text: &str) -> Result<String> {
        let conversation = self.conversation(place).await?;
        let answer = self
            .store
            .execute(&format!(
                "LET $w = CREATE ONLY type::record('wake', rand::ulid()) CONTENT {{ \
                   conversation: {conversation}, reason: 'timer', trigger: {timer}, \
                   text: {text}, state: 'pending' }};\n\
                 UPDATE {timer} SET state = 'fired', fired_at = time::now(), wake = $w.id;\n\
                 RETURN <string> $w.id;",
                timer = record_in("timer", timer)?,
                text = json!(text),
            ))
            .await?;
        created(&answer).ok_or_else(|| Error::Store("the database made no wake".into()))
    }

    /// The same for a routine: its wake, its run row and its next time, of one piece.
    ///
    /// Written together for the same reason a timer is, and so a wake can always be traced to
    /// the routine that made it. `next_at` NONE stops it (a cron whose time
    /// never comes).
    pub async fn fire_routine(
        &self,
        routine: &str,
        place: &str,
        text: &str,
        next_at: Option<DateTime<Utc>>,
    ) -> Result<String> {
        let conversation = self.conversation(place).await?;
        let next = next_at.map_or_else(|| "NONE".to_string(), instant);
        let answer = self
            .store
            .execute(&format!(
                "LET $w = CREATE ONLY type::record('wake', rand::ulid()) CONTENT {{ \
                   conversation: {conversation}, reason: 'timer', text: {text}, \
                   state: 'pending' }};\n\
                 LET $run = CREATE ONLY type::record('routine_run', rand::ulid()) CONTENT {{ \
                   routine: {routine}, result: 'woke', wake: $w.id, ended_at: time::now() }};\n\
                 UPDATE {routine} SET next_at = {next}, failing = false;\n\
                 RETURN <string> $w.id;",
                routine = record_in("routine", routine)?,
                text = json!(text),
            ))
            .await?;
        created(&answer).ok_or_else(|| Error::Store("the database made no wake".into()))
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

    /// Record how a wake's turn ended.
    ///
    /// `Failed` is not `Silent`: a turn that chose silence consumed its wake, and one that
    /// could not run did not. Keeping them apart is what lets a later look tell a bug from a
    /// decision.
    pub async fn finished(&self, wake: &str, outcome: Outcome) -> Result<()> {
        let state = match outcome {
            Outcome::Answered => "done",
            Outcome::Silent => "skipped",
            Outcome::Failed => "failed",
        };
        self.store
            .execute(&format!(
                "UPDATE {} SET state = '{state}', finished_at = time::now() RETURN NONE;",
                record_in("wake", wake)?
            ))
            .await?;
        Ok(())
    }

    /// Record that a routine came due and nobody could run it: its wake is failed and the
    /// routine says so until one succeeds, which keeps a broken routine from repeating the
    /// same complaint every tick.
    pub async fn routine_failed(&self, routine: &str, wake: Option<&str>) -> Result<()> {
        if let Some(wake) = wake
            && let Ok(wake) = record_in("wake", wake)
        {
            self.store
                .execute(&format!(
                    "UPDATE {wake} SET state = 'failed', finished_at = time::now() RETURN NONE;"
                ))
                .await?;
        }
        self.store
            .execute(&format!(
                "UPDATE {} SET failing = true RETURN NONE;",
                record_in("routine", routine)?
            ))
            .await?;
        Ok(())
    }

    /// Whether a routine's previous firing is still waiting to be run.
    ///
    /// A routine whose last wake is pending or running has not finished what it started, and
    /// firing it again would queue a second turn behind the first.
    pub async fn routine_busy(&self, routine: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT VALUE state FROM wake WHERE id IN (\
                   SELECT VALUE wake FROM routine_run WHERE routine = {} \
                   ORDER BY started_at DESC LIMIT 1);",
                record_in("routine", routine)?
            ))
            .await?;
        Ok(answer.as_array().is_some_and(|states| {
            states.iter().any(|state| {
                matches!(state.as_str(), Some("pending" | "running"))
            })
        }))
    }

    /// Put wakes a dead process left `running` back in the queue. Called once, at start.
    pub async fn requeue(&self) -> Result<usize> {
        let answer = self
            .store
            .execute("UPDATE wake SET state = 'pending' WHERE state = 'running' RETURN BEFORE;")
            .await?;
        Ok(answer.as_array().map_or(0, Vec::len))
    }

    /// Add or replace a routine by name, from the schedule it repeats by.
    pub async fn set_routine(&self, schedule: &RoutineSchedule) -> Result<String> {
        if schedule.every_ms.is_some() && schedule.cron.is_some() {
            return Err(Error::Store(
                "a routine repeats by interval or by cron, not both".into(),
            ));
        }
        let existing = self.routine_named(&schedule.name).await?;
        let set = format!(
            "SET name = {name}, place = {place}, every_ms = {every}, cron = {cron}, tz = {tz}, \
             note = {note}, next_at = {next_at}",
            name = json!(schedule.name),
            place = optional(schedule.place.as_deref()),
            every = optional(schedule.every_ms),
            cron = optional(schedule.cron.as_deref()),
            tz = optional(schedule.tz.as_deref()),
            note = optional(schedule.note.as_deref()),
            next_at = schedule
                .next_at
                .map_or_else(|| "NONE".to_string(), instant),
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

    /// One routine by its `routine:<ulid>` id, as a cron fire names it.
    pub async fn routine_by_id(&self, id: &str) -> Result<Option<Routine>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, name, place, note, every_ms, next_at, cron, tz, failing \
                 FROM routine WHERE id = {} LIMIT 1;",
                record_in("routine", id)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(routine))
    }

    /// Every routine, by name.
    pub async fn routines(&self) -> Result<Vec<Routine>> {
        let answer = self
            .store
            .execute(
                "SELECT <string> id AS id, name, place, note, every_ms, next_at, cron, tz, failing \
                 FROM routine ORDER BY name;",
            )
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(routine).collect())
            .unwrap_or_default())
    }

    /// How many times a routine has fired, as its `routine_run` rows say.
    ///
    /// Kept as a number rather than a list because that is what a caller asks: whether a
    /// firing happened, and how many before this one.
    pub async fn firings(&self, routine: &str) -> Result<usize> {
        let answer = self
            .store
            .execute(&format!(
                // Not `SELECT VALUE count()`: that answers `[N]`, and the row below is what
                // reads a `count` field. Measured against the live server, not assumed.
                "SELECT count() FROM routine_run WHERE routine = {} GROUP ALL;",
                record_in("routine", routine)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("count"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize)
    }

    /// The routines that came due at or before `now`.
    pub async fn due_routines(&self, now: DateTime<Utc>, limit: usize) -> Result<Vec<Routine>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, name, place, note, every_ms, next_at, cron, tz, failing \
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

    /// Move a routine's next firing on.
    ///
    /// `failing` is left alone: only a firing that worked clears it (`fire_routine`), so a
    /// routine that keeps failing does not look healthy between attempts.
    pub async fn advance_routine(&self, id: &str, next_at: Option<DateTime<Utc>>) -> Result<()> {
        let next = next_at.map_or_else(|| "NONE".to_string(), instant);
        self.store
            .execute(&format!(
                "UPDATE {} SET next_at = {next} RETURN NONE;",
                record_in("routine", id)?
            ))
            .await?;
        Ok(())
    }
}

/// The same, restricted to one table: an id the model handed back is not a licence to name
/// any row in the database.
fn record_in(table: &str, id: &str) -> Result<String> {
    let id = record(id)?;
    if !id.starts_with(&format!("{table}:")) {
        return Err(Error::Store(format!("`{id}` is not a {table}")));
    }
    Ok(id)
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
        tz: row.get("tz").and_then(Value::as_str).map(str::to_string),
        failing: row.get("failing").and_then(Value::as_bool).unwrap_or(false),
    })
}
