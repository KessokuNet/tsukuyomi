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
    /// When set (0021), a firing starts a task with this brief instead of
    /// waking with `note`.
    pub brief: Option<String>,
    /// The shell command a firing runs (0003's `command`), when it runs one
    /// instead of waking with `note` or starting a task with `brief`.
    pub command: Option<String>,
    /// How long a command firing may run, in milliseconds. `0` is a row
    /// written before the runner existed (or by a caller that gave no
    /// timeout); the clock bounds such a run by its default (10m).
    pub timeout_ms: i64,
    /// note, run or child: which payload this routine carries (0027), as
    /// written by `set_routine`; `None` on a row written before the column.
    pub kind: Option<String>,
    /// Whether the scheduler fires it (0027); false holds it without
    /// deleting it.
    pub enabled: bool,
    /// The `[profiles.<name>]` a firing that starts model work runs on
    /// (0028); `None` is the bot's default profile. Stored for every
    /// kind, but only a `brief` firing starts model work (a durable
    /// task on the resolved model; an ephemeral child still runs on the
    /// hub's default) — a note/command firing starts none, and its wake
    /// turn runs under the place's normal profile.
    pub profile: Option<String>,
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

impl Routine {
    /// The routine's kind: the stored `kind` (0027) when it was written,
    /// else the payload it carries — a command is a run, a brief is a
    /// child, the rest wake with a note. Exactly one payload is set on a
    /// row `set_routine` wrote, so the fallback only ever reads a row an
    /// older writer made.
    pub fn kind_of(&self) -> &'static str {
        match self.kind.as_deref() {
            Some("run") => "run",
            Some("child") => "child",
            Some("note") => "note",
            _ if self.command.is_some() => "run",
            _ if self.brief.is_some() => "child",
            _ => "note",
        }
    }
}

/// How a routine repeats, as [`Schedule::set_routine`] takes it: either an
/// interval or a cron expression in a zone, never both, plus where it wakes
/// and what it says.
#[derive(Debug, Clone, PartialEq)]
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
    /// When set, a firing starts a task with this brief (0021).
    pub brief: Option<String>,
    /// The shell command a firing runs; `None` clears it when a routine is
    /// replaced by a note or brief one.
    pub command: Option<String>,
    /// How long a command firing may run, in milliseconds; `0` asks for the
    /// runner's default bound.
    pub timeout_ms: i64,
    /// Whether the scheduler fires it (0027). Setting a routine defaults
    /// to armed; the import names the held ones (`enabled = false`)
    /// explicitly. Not derived with the rest of the defaults: a held
    /// routine must be asked for, never arrived at by forgetting the field.
    pub enabled: bool,
    /// The `[profiles.<name>]` this routine asks for (0028); `None` is
    /// the bot's default. See [`Routine::profile`].
    pub profile: Option<String>,
    /// When it fires next. `None` stops it until set again.
    pub next_at: Option<DateTime<Utc>>,
}

impl Default for RoutineSchedule {
    /// Armed, with no timeout: the shape every caller that only names a
    /// note and a time meant before `enabled` existed.
    fn default() -> Self {
        Self {
            name: String::new(),
            place: None,
            every_ms: None,
            cron: None,
            tz: None,
            note: None,
            brief: None,
            command: None,
            timeout_ms: 0,
            enabled: true,
            profile: None,
            next_at: None,
        }
    }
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

/// One command firing, as the background-job tools read it: its run row
/// joined to the routine it came from, so a caller names the job by the
/// routine's name (`bg-<name>`) and reads the command beside its end.
#[derive(Debug, Clone, PartialEq)]
pub struct CommandRun {
    /// `routine_run:<ulid>`.
    pub id: String,
    /// `routine:<ulid>`: the routine this firing ran.
    pub routine: String,
    /// The routine's name.
    pub name: String,
    /// The shell command the firing ran, when the routine carries one.
    pub command: Option<String>,
    /// `running`, `exit`, `timeout`, `error` or `stopped` (see
    /// `routine_run.result`).
    pub result: String,
    /// The command's exit code, when it exited.
    pub exit_code: Option<i64>,
    /// The command's output tail, as settled by `command_finished`;
    /// `None` while it runs (the tail is only kept at its end).
    pub output: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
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
    /// `request_id` makes it idempotent: arming the same id twice gives back the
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

    /// Record that a routine's firing started its task and worked: clears
    /// `failing`, the success twin of `routine_failed`, and writes the
    /// firing row naming the task (`routine_run.result = 'child'`).
    pub async fn routine_started(&self, routine: &str, task: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "LET $run = CREATE ONLY type::record('routine_run', rand::ulid()) CONTENT {{ \
                   routine: {}, result: 'child', child: {}, ended_at: time::now() }}; \
                 UPDATE {} SET failing = false RETURN NONE;",
                record_in("routine", routine)?,
                record_in("child", task)?,
                record_in("routine", routine)?,
            ))
            .await?;
        Ok(())
    }

    /// Begin a command firing: its `running` run row and its next time, of
    /// one piece, so a firing that comes due while the command still runs
    /// sees the row (see `routine_busy`) rather than starting a second run.
    /// The clock settles the row with `command_finished` when the command
    /// ends, times out or cannot start.
    pub async fn command_started(
        &self,
        routine: &str,
        next_at: Option<DateTime<Utc>>,
    ) -> Result<String> {
        let next = next_at.map_or_else(|| "NONE".to_string(), instant);
        let answer = self
            .store
            .execute(&format!(
                "LET $run = CREATE ONLY type::record('routine_run', rand::ulid()) CONTENT {{ \
                   routine: {}, result: 'running' }}; \
                 UPDATE {} SET next_at = {next} RETURN NONE; \
                 RETURN <string> $run.id;",
                record_in("routine", routine)?,
                record_in("routine", routine)?,
            ))
            .await?;
        created(&answer).ok_or_else(|| Error::Store("the database made no run".into()))
    }

    /// Settle a command firing (the `finish` operation): the run row says how it
    /// ended — `exit` with its code, `timeout`, or `error` with why in
    /// `output` — `ended_at` is stamped, and `failing` becomes `failing`
    /// (cleared by a success, set by a failure). When `wake` is given its
    /// row is made and linked from the run, of the same piece: the clock
    /// passes one for a success (the output is the news) and for the first
    /// failure of a streak, never for a failure that follows a failure.
    pub async fn command_finished(
        &self,
        run: &str,
        routine: &str,
        result: &str,
        exit_code: Option<i64>,
        output: &str,
        wake: Option<(&str, &str)>,
        failing: bool,
    ) -> Result<()> {
        let wake_line = match wake {
            Some((place, text)) => {
                format!(
                    "LET $w = CREATE ONLY type::record('wake', rand::ulid()) CONTENT {{ \
                       conversation: {}, reason: 'timer', text: {}, state: 'pending' }}; ",
                    self.conversation(place).await?,
                    json!(text)
                )
            }
            None => String::new(),
        };
        let wake_field = if wake.is_some() { ", wake = $w.id" } else { "" };
        let exit = exit_code.map_or_else(|| "NONE".to_string(), |code| code.to_string());
        let failing = if failing { "true" } else { "false" };
        self.store
            .execute(&format!(
                "{wake_line}UPDATE {} SET result = {result}, exit_code = {exit}, output = {}, \
                   ended_at = time::now(){wake_field}; \
                 UPDATE {} SET failing = {failing} RETURN NONE;",
                record_in("routine_run", run)?,
                optional((!output.is_empty()).then_some(output)),
                record_in("routine", routine)?,
                result = json!(result),
            ))
            .await?;
        Ok(())
    }

    /// Settle command runs a dead process left `running` as `stopped`
    /// (the startup settle), returning how many. Called once, at start,
    /// beside `requeue`: the rows are the queue, so a run nobody is
    /// executing must not keep its routine busy for ever.
    pub async fn settle_running_runs(&self) -> Result<usize> {
        let answer = self
            .store
            .execute(
                "UPDATE routine_run SET result = 'stopped', ended_at = time::now() \
                 WHERE result = 'running' RETURN BEFORE;",
            )
            .await?;
        Ok(answer.as_array().map_or(0, Vec::len))
    }

    /// Whether a routine's previous firing is still waiting to be run.
    ///
    /// A routine whose last wake is pending or running has not finished what it started, and
    /// firing it again would queue a second turn behind the first.
    pub async fn routine_busy(&self, routine: &str) -> Result<bool> {
        // A command still running (its row says so) is busy exactly as a
        // wake still waiting is: a firing is skipped while the last run
        // runs, command or wake alike.
        let running = self
            .store
            .execute(&format!(
                "SELECT count() FROM routine_run WHERE routine = {} AND result = 'running' GROUP ALL;",
                record_in("routine", routine)?
            ))
            .await?;
        if running.as_array().and_then(|rows| rows.first()).and_then(|row| row.get("count")).and_then(Value::as_u64).unwrap_or(0) > 0 {
            return Ok(true);
        }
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
        // Exactly one payload: a note to wake with, a command to run, or a
        // brief to start a child with. None of the three is a routine that
        // does nothing on a schedule, and two of them would leave which
        // firing a due row makes to a precedence nobody chose.
        let payloads = [
            schedule.note.as_deref(),
            schedule.command.as_deref(),
            schedule.brief.as_deref(),
        ]
        .iter()
        .filter(|payload| payload.is_some_and(|text| !text.trim().is_empty()))
        .count();
        if payloads != 1 {
            return Err(Error::Store(
                "a routine carries exactly one of note, command or brief".into(),
            ));
        }
        let kind = if schedule.command.is_some() {
            "run"
        } else if schedule.brief.is_some() {
            "child"
        } else {
            "note"
        };
        let existing = self.routine_named(&schedule.name).await?;
        let set = format!(
            "SET name = {name}, place = {place}, every_ms = {every}, cron = {cron}, tz = {tz}, \
             note = {note}, brief = {brief}, command = {command}, kind = {kind}, \
             profile = {profile}, \
             timeout_ms = {timeout_ms}, enabled = {enabled}, next_at = {next_at}",
            name = json!(schedule.name),
            place = optional(schedule.place.as_deref()),
            every = optional(schedule.every_ms),
            cron = optional(schedule.cron.as_deref()),
            tz = optional(schedule.tz.as_deref()),
            note = optional(schedule.note.as_deref()),
            brief = optional(schedule.brief.as_deref()),
            command = optional(schedule.command.as_deref()),
            kind = json!(kind),
            profile = optional(schedule.profile.as_deref()),
            timeout_ms = schedule.timeout_ms,
            enabled = schedule.enabled,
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
                "SELECT <string> id AS id, name, place, note, brief, command, kind, profile, enabled, timeout_ms, every_ms, next_at, cron, tz, failing \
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
                "SELECT <string> id AS id, name, place, note, brief, command, kind, profile, enabled, timeout_ms, every_ms, next_at, cron, tz, failing \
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

    /// The most recent background command runs, newest first: firings of
    /// the routines the `background` tool names `bg-<name>`, which is the
    /// whole of what marks a command routine as a job rather than a
    /// schedule somebody armed on purpose (there is no jobs table, and a
    /// name prefix is the marker that already exists). The prefix filter
    /// is this module's, over the routine rows, not the query's.
    pub async fn command_runs(&self, limit: usize) -> Result<Vec<CommandRun>> {
        let routines: Vec<String> = self
            .routines()
            .await?
            .into_iter()
            .filter(|routine| routine.name.starts_with("bg-"))
            .map(|routine| routine.id)
            .collect();
        if routines.is_empty() {
            return Ok(Vec::new());
        }
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> routine AS routine_id, \
                 routine.name AS routine_name, routine.command AS command, result, \
                 exit_code, output, started_at, ended_at FROM routine_run \
                 WHERE routine IN {} ORDER BY started_at DESC LIMIT {};",
                Value::Array(routines.into_iter().map(Value::String).collect()),
                limit,
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(command_run).collect())
            .unwrap_or_default())
    }

    /// One command run by its `routine_run:<ulid>` id.
    pub async fn command_run(&self, id: &str) -> Result<Option<CommandRun>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> routine AS routine_id, \
                 routine.name AS routine_name, routine.command AS command, result, \
                 exit_code, output, started_at, ended_at FROM routine_run \
                 WHERE id = {} LIMIT 1;",
                record_in("routine_run", id)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(command_run))
    }

    /// The latest command run of the routine named `name`, when it has
    /// run: what a job name resolves to when callers hold the name
    /// `background` gave them rather than a run id.
    pub async fn latest_command_run(&self, name: &str) -> Result<Option<CommandRun>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> routine AS routine_id, \
                 routine.name AS routine_name, routine.command AS command, result, \
                 exit_code, output, started_at, ended_at FROM routine_run \
                 WHERE routine.name = {} ORDER BY started_at DESC LIMIT 1;",
                json!(name)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(command_run))
    }

    /// The routine named `name`, when there is one.
    pub async fn routine_by_name(&self, name: &str) -> Result<Option<Routine>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, name, place, note, brief, command, kind, profile, enabled, timeout_ms, every_ms, next_at, cron, tz, failing \
                 FROM routine WHERE name = {} LIMIT 1;",
                json!(name)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(routine))
    }

    /// The routines that came due at or before `now`.
    pub async fn due_routines(&self, now: DateTime<Utc>, limit: usize) -> Result<Vec<Routine>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, name, place, note, brief, command, kind, profile, enabled, timeout_ms, every_ms, next_at, cron, tz, failing \
                 FROM routine WHERE enabled = true AND next_at != NONE AND next_at <= {now} \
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
        brief: row.get("brief").and_then(Value::as_str).map(str::to_string),
        command: row.get("command").and_then(Value::as_str).map(str::to_string),
        kind: row.get("kind").and_then(Value::as_str).map(str::to_string),
        profile: row.get("profile").and_then(Value::as_str).map(str::to_string),
        enabled: row.get("enabled").and_then(Value::as_bool).unwrap_or(true),
        timeout_ms: row.get("timeout_ms").and_then(Value::as_i64).unwrap_or(0),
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

fn command_run(row: &Value) -> Option<CommandRun> {
    let started = |key: &str| {
        row.get(key)
            .and_then(Value::as_str)
            .and_then(|at| DateTime::parse_from_rfc3339(at).ok())
            .map(|at| at.with_timezone(&Utc))
    };
    Some(CommandRun {
        id: row.get("id")?.as_str()?.to_string(),
        routine: row
            .get("routine_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        name: row
            .get("routine_name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        command: row.get("command").and_then(Value::as_str).map(str::to_string),
        result: row
            .get("result")
            .and_then(Value::as_str)
            .unwrap_or("running")
            .to_string(),
        exit_code: row.get("exit_code").and_then(Value::as_i64),
        output: row.get("output").and_then(Value::as_str).map(str::to_string),
        started_at: started("started_at"),
        ended_at: started("ended_at"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_routine(kind: Option<&str>, command: Option<&str>, brief: Option<&str>) -> Routine {
        Routine {
            id: "routine:test".to_string(),
            name: "test".to_string(),
            place: None,
            note: None,
            brief: brief.map(str::to_string),
            command: command.map(str::to_string),
            kind: kind.map(str::to_string),
            profile: None,
            enabled: true,
            timeout_ms: 0,
            every_ms: None,
            next_at: None,
            failing: false,
            cron: None,
            tz: None,
        }
    }

    #[test]
    fn a_routines_kind_is_stored_or_read_from_its_payload() {
        // Misreading the kind misfires the routine (a command woken as a
        // note, a brief run through a shell), so the rule is pinned here
        // rather than in a live suite.
        assert_eq!(a_routine(None, Some("true"), None).kind_of(), "run");
        assert_eq!(a_routine(None, None, Some("look")).kind_of(), "child");
        assert_eq!(a_routine(None, None, None).kind_of(), "note");
        // The stored kind (0027) wins over the payload columns.
        assert_eq!(a_routine(Some("child"), Some("true"), None).kind_of(), "child");
        // A schedule nobody held is armed: `..Default::default()` callers
        // meant the behaviour they had before `enabled` existed.
        assert!(RoutineSchedule::default().enabled);
    }
}
