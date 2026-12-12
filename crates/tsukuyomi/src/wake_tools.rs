//! Timers and routines as tools: what the agent arms, lists and disarms.
//!
//! Shaped like `pots__wake` and `pots__routine`, because the arguments are the part a model
//! has seen before: `in`/`at`/`note`/`id`/`list`/`cancel` for a wake, and an `action` with a
//! name for a routine. What differs is that these take a `place`, because tsukuyomi's tools are
//! context-free — the model copies the address it is answering in, exactly as it does for
//! `send`.
//!
//! Nothing here runs a turn. A timer writes a row; the clock (`clock.rs`) turns what came due
//! into a wake and hands it to the hub.
//!
//! The job tools (`background`, `jobs`, `job_output`, `job_stop`) are this
//! surface's shell-work half, and they deliberately run on the routine
//! machinery rather than the task machinery: `background` arms a one-shot
//! command routine (`bg-<name>`, due now), the clock runs it with its
//! bounded runner, and the run's row (`routine_run`) is the record — its
//! output tail, exit code and end. A *task* is model work: an agent in its
//! own conversation, started with a brief, answering at its end (see
//! `tasks.rs`). A background job is shell work only — no model, no
//! conversation of its own, nothing to brief — which is why it is a
//! routine and not a command-typed task: the routine row already carries
//! the command, its timeout and exactly-one-payload validation, and its
//! wake already says how the command ended. The two surfaces meet only
//! where they should: either can be started from inside the other (a
//! task's turn carries these tools), and a job's end wakes `place` like
//! any routine firing.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::schedule::{CommandRun, Routine, RoutineSchedule, Schedule};

use crate::scheduler::CronTrigger;

/// How far ahead a timer may be armed: a year. Past that a delay is almost certainly a bug
/// (a unit mix-up), and the row would outlive the reason for it.
const LONGEST: TimeDelta = TimeDelta::days(365);
/// How many a routine may repeat by: one second. Anything shorter is a spin, not a schedule.
const SHORTEST_MS: i64 = 1_000;
/// How long a command run may take when the routine gives no `timeout`:
/// the default for a `--run` routine.
const DEFAULT_TIMEOUT_MS: i64 = 10 * 60_000;

/// The `wake` and `routine` tools, beside every tool `tools` serves.
pub struct WakeTools {
    schedule: Schedule,
    tools: Arc<dyn ToolHost>,
    /// Where cron schedules are mirrored when the backend is `nats`; the
    /// clock reconciles any publish this misses.
    trigger: Option<Arc<dyn CronTrigger>>,
    /// The clock's registry of running commands, shared with it at
    /// wiring: what `job_stop` signals to end a running job for real.
    /// `None` (unwired) means a running job cannot be stopped from here,
    /// and `job_stop` says so rather than pretending.
    commands: Option<Arc<crate::clock::RunningCommands>>,
}

impl WakeTools {
    /// The timetable tools over `schedule`, beside `tools`.
    pub fn new(schedule: Schedule, tools: Arc<dyn ToolHost>) -> Self {
        Self {
            schedule,
            tools,
            trigger: None,
            commands: None,
        }
    }

    /// The same tools, mirroring cron routines into `trigger` as they are
    /// armed and removed. A mirror that fails is logged: the row is the
    /// intent and the clock's reconcile republishes it.
    pub fn with_trigger(mut self, trigger: Arc<dyn CronTrigger>) -> Self {
        self.trigger = Some(trigger);
        self
    }

    /// Share the clock's running-command registry with these tools, so
    /// `job_stop` signals the runner that is executing the job.
    pub fn with_commands(mut self, commands: Arc<crate::clock::RunningCommands>) -> Self {
        self.commands = Some(commands);
        self
    }

    /// The names this host answers itself.
    const NAMES: [&'static str; 6] = [
        "wake",
        "routine",
        "background",
        "jobs",
        "job_output",
        "job_stop",
    ];

    /// The timetable and job tools, as the model sees them.
    fn definitions(&self) -> Vec<ToolDef> {
        let object = |properties: Value, required: &[&str]| json!({ "type": "object", "properties": properties, "required": required });
        vec![
            ToolDef::new(
                "wake",
                "Set, list or cancel a timed wake: a turn in a conversation, later. \
                 place: the conversation to wake, an address copied from the message you are \
                 answering (`discord:#123`). Set with in (90s, 30m, 2h, 1d) or at (an ISO time \
                 or Unix ms), note (what the wake is for, in your own words) and optionally id \
                 (arming the same id twice is one wake). With neither in nor at it goes now. \
                 list: true lists what is armed for that place; cancel: <id> disarms one. \
                 Returns the timer's id, or what is armed.",
                object(
                    json!({
                        "place": { "type": "string" },
                        "in": { "type": "string" },
                        "at": { "type": ["string", "number"] },
                        "note": { "type": "string" },
                        "id": { "type": "string" },
                        "list": { "type": "boolean" },
                        "cancel": { "type": "string" }
                    }),
                    &["place"],
                ),
            ),
            ToolDef::new(
                "routine",
                "Add, list or remove a routine: work that comes back on its own. action is \
                 add, list or remove. add takes name (letters, digits, - and _), place (the \
                 conversation it wakes, as an address), a timing — every (90s, 30m, 2h, 1d), cron (a five-field expression \"0 9 * * 1-5\", with an optional tz naming an IANA zone such as Asia/Tokyo; without one it fires in this machine's zone), or after (90s, 30m, 2h, 1d; also `in`, and `timeout` with no command) to fire once after that long — and exactly one kind of work: note (what the wake says; needs place), brief (also `child`: start a task with it forked from place, or an ephemeral child session when there is no place), or command (also `run`: a shell command run at each firing; its output wakes the place when it has one, and a failure wakes it once per failure streak). place is required for note and optional for brief and command. profile (optional) names a configured profile for model work a brief firing starts; it is stored for any kind, but a note or command firing starts no model run, so it changes nothing there. enabled: false holds the routine without firing it. With command, timeout (90s, 30m, 2h, 1d) stops a run after that long; default 10m. remove takes name. Listing answers every routine with its next time.",
                object(
                    json!({
                        "action": { "type": "string", "enum": ["add", "list", "remove"] },
                        "name": { "type": "string" },
                        "place": { "type": "string" },
                        "every": { "type": "string" },
                        "cron": { "type": "string" },
                        "tz": { "type": "string" },
                        "note": { "type": "string" },
                        "brief": { "type": "string" },
                        "child": { "type": "string" },
                        "enabled": { "type": "boolean" },
                        "profile": { "type": "string" },
                        "command": { "type": "string" },
                        "run": { "type": "string" },
                        "timeout": { "type": ["string", "number"] },
                        "after": { "type": "string" },
                        "in": { "type": "string" }
                    }),
                    &["action"],
                ),
            ),
            ToolDef::new(
                "background",
                "Run a shell command in the background and return at once: the turn stays free, and when the command ends a wake tells how it ended, with its exit code and the last lines of its output. For shell work that takes minutes — a build, a test suite, a download — when its answer can wait. This is shell work only, no model runs it: model work in parallel is a `task` with a brief, not a background job. command: one string, what bash would run, or a list of words run exactly as given. name: optional (lowercase letters, digits and dashes, starting with a letter or digit); without one it comes from the command. A name a job is still running under is not reused — a number is added. timeout: how long it may run (90s, 30m, 2h, 1d, or a number of milliseconds); default 10m, and a run past it is stopped and reported as a timeout. place: optional, the conversation its end wakes, an address copied from the message you are answering; without one no wake is made and the end is kept on the job, read with job_output. Returns the job's name: jobs lists them, job_output reads one, job_stop ends one. Not for a quick command: `bash` answers that in the same step.",
                object(
                    json!({
                        "command": { "type": ["string", "array"], "items": { "type": "string" } },
                        "name": { "type": "string" },
                        "place": { "type": "string" },
                        "timeout": { "type": ["string", "number"] }
                    }),
                    &["command"],
                ),
            ),
            ToolDef::new(
                "jobs",
                "List your background jobs, newest first: each one's name, how it is doing (running, or how it ended — exit code, timeout, error, stopped), its command, when it started and its last line of output. These are shell commands started with `background`; model work running in parallel lists under the `task` tool, not here.",
                object(json!({}), &[]),
            ),
            ToolDef::new(
                "job_output",
                "What a background job wrote: how it ended, and the last lines of its output. name: the job name `background` returned it under (its `routine_run` id, as `jobs` shows, also works). n: how many lines, 40 at most, 40 by default; what is kept is the last 20 lines at most. A job still running has no stored output yet — output is kept when it ends.",
                object(
                    json!({
                        "name": { "type": "string" },
                        "n": { "type": "number" }
                    }),
                    &["name"],
                ),
            ),
            ToolDef::new(
                "job_stop",
                "Stop a running background job, with everything it started, so that it wakes no one. name: the job name `background` returned it under (its `routine_run` id also works). Returns how the job settled and its last output; a job that already ended is reported as ended, not stopped.",
                object(json!({ "name": { "type": "string" } }), &["name"]),
            ),
        ]
    }

    /// `wake`: set, list or cancel.
    async fn wake(&self, arguments: &Value) -> Result<Value> {
        let place = text(arguments, "place")?;
        if arguments.get("list").and_then(Value::as_bool) == Some(true) {
            let armed = self.schedule.armed(place).await?;
            if armed.is_empty() {
                return Ok(Value::String(format!("Nothing is armed for {place}.")));
            }
            let lines: Vec<String> = armed
                .iter()
                .map(|armed| {
                    let when = armed
                        .due_at
                        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                        .unwrap_or_else(|| "unknown".to_string());
                    let note = armed.note.as_deref().unwrap_or("");
                    format!("- {} at {when}: {note}", armed.id)
                })
                .collect();
            return Ok(Value::String(lines.join("\n")));
        }
        if let Some(id) = arguments.get("cancel").and_then(Value::as_str) {
            let was = self.schedule.cancel(id).await?;
            return Ok(Value::String(if was {
                format!("Cancelled {id}.")
            } else {
                format!("Nothing armed as {id}.")
            }));
        }
        let now = Utc::now();
        let due = match (
            arguments.get("in").and_then(Value::as_str),
            arguments.get("at"),
        ) {
            (Some(after), _) => now + asked(after)?,
            (None, Some(at)) => instant(at)?,
            (None, None) => now,
        };
        let wait = due - now;
        if wait > LONGEST {
            return Err(Error::Tool(format!(
                "{wait} is further out than a timer may be armed ({LONGEST}); name a shorter wait"
            )));
        }
        let note = arguments
            .get("note")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let id = arguments.get("id").and_then(Value::as_str);
        let timer = self.schedule.arm(place, due, &note, id).await?;
        let when = due.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        Ok(Value::String(if timer.is_fresh() {
            format!("Armed {} for {when}.", timer.id)
        } else {
            // The id is the reservation: a retried call finds the timer it made, whatever
            // became of it, and says so rather than pretending to arm another.
            format!(
                "{} is already {} — nothing new was armed. Give a new id to arm another.",
                timer.id, timer.state
            )
        }))
    }

    /// `background`: start one shell command now, as a one-shot command
    /// routine due immediately (`bg-<name>`, single `command` payload, so
    /// the store's exactly-one-payload rule holds by construction). The
    /// clock fires it within its tick, runs it bounded by `timeout`, and
    /// settles the run row this tool's other three read. A name still
    /// running — or armed and not yet fired — is never reused under a new
    /// command: numbering moves on, as pots' job names do, rather than a
    /// second command silently replacing the first one's routine.
    async fn background(&self, arguments: &Value) -> Result<Value> {
        let command = match arguments.get("command") {
            Some(Value::String(text)) => text.trim().to_string(),
            Some(Value::Array(words))
                if !words.is_empty() && words.iter().all(Value::is_string) => words
                    .iter()
                    .filter_map(Value::as_str)
                    .map(quote_word)
                    .collect::<Vec<_>>()
                    .join(" "),
            _ => {
                return Err(Error::Tool(
                    "background needs `command`: what bash would run, or the same words as a list"
                        .to_string(),
                ));
            }
        };
        if command.is_empty() {
            return Err(Error::Tool(
                "background needs `command`: what bash would run, or the same words as a list"
                    .to_string(),
            ));
        }
        let place = arguments
            .get("place")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|place| !place.is_empty())
            .map(str::to_string);
        let timeout_ms = match arguments.get("timeout") {
            None => DEFAULT_TIMEOUT_MS,
            Some(Value::Number(ms)) => ms
                .as_i64()
                .filter(|ms| *ms > 0)
                .ok_or_else(|| Error::Tool("timeout must be more than 0".to_string()))?,
            Some(_) => {
                let span = asked(text(arguments, "timeout")?)?;
                if span.num_milliseconds() <= 0 {
                    return Err(Error::Tool("timeout must be more than 0".to_string()));
                }
                span.num_milliseconds()
            }
        };
        let slug = match arguments.get("name").and_then(Value::as_str) {
            Some(name) => {
                let name = name.trim();
                if job_name_problem(name) {
                    return Err(Error::Tool(format!(
                        "bad job name `{name}`: use lowercase letters, digits and \"-\", starting with a letter or digit, at most 32 characters"
                    )));
                }
                name.to_string()
            }
            None => {
                let derived = slug_of(&command);
                if derived.is_empty() {
                    "job".to_string()
                } else {
                    derived
                }
            }
        };
        let base: String = slug.chars().take(24).collect();
        let base = base.trim_end_matches('-');
        let mut chosen: Option<String> = None;
        for index in 1..=20 {
            let bare = if index == 1 {
                base.to_string()
            } else {
                format!("{base}-{index}")
            };
            match self.schedule.routine_by_name(&format!("bg-{bare}")).await? {
                None => {
                    chosen = Some(bare);
                    break;
                }
                Some(routine) => {
                    let busy = routine.next_at.is_some()
                        || self
                            .schedule
                            .routine_busy(&routine.id)
                            .await
                            .unwrap_or(false);
                    if !busy {
                        chosen = Some(bare);
                        break;
                    }
                }
            }
        }
        let Some(bare) = chosen else {
            return Err(Error::Tool(format!(
                "20 jobs named {slug} are already running; give this one another name"
            )));
        };
        let routine_name = format!("bg-{bare}");
        let id = self
            .schedule
            .set_routine(&RoutineSchedule {
                name: routine_name.clone(),
                place: place.clone(),
                command: Some(command.clone()),
                timeout_ms,
                next_at: Some(Utc::now()),
                ..Default::default()
            })
            .await?;
        let wake_line = if place.is_some() {
            " Its end wakes the place you named."
        } else {
            " No place was named, so its end is kept on the job: read it with job_output."
        };
        Ok(Value::String(format!(
            "Started job {bare} ({routine_name}, {id}). It runs now; this turn goes on without it.\nCommand: {command}\nTimeout: {timeout_ms}ms.{wake_line}\nA wake tells you how it ended; until then, jobs lists it, job_output reads it and job_stop ends it."
        )))
    }

    /// `jobs`: the recent background runs, newest first.
    async fn jobs(&self) -> Result<Value> {
        let runs = self.schedule.command_runs(20).await?;
        if runs.is_empty() {
            return Ok(Value::String(
                "No background jobs yet. Start one with background.".to_string(),
            ));
        }
        let lines: Vec<String> = runs
            .iter()
            .map(|run| {
                let started = run
                    .started_at
                    .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                    .unwrap_or_else(|| "unknown".to_string());
                let mut line = format!(
                    "- {} [{}] run {} since {started}: {}",
                    bare_name(&run.name),
                    job_state(run),
                    run.id,
                    run.command.as_deref().unwrap_or_default()
                );
                if let Some(last) = last_output_line(run) {
                    line.push_str(&format!("\n  last: {last}"));
                }
                line
            })
            .collect();
        Ok(Value::String(format!(
            "{} background job(s), newest first:\n{}",
            runs.len(),
            lines.join("\n")
        )))
    }

    /// The routine and its latest run a job handle names: the name
    /// `background` returned (`bg-<name>` also accepted), a `routine:<id>`,
    /// or a `routine_run:<id>` for one specific run. Only `bg-` routines
    /// are jobs — a recurring command routine somebody armed on purpose is
    /// not one, and naming it here is refused rather than stopped or read
    /// as a job. `(None, None)` never returns: an unknown handle is an
    /// error; `(Some(routine), None)` is a job armed but not yet fired.
    async fn resolve_job(
        &self,
        arguments: &Value,
    ) -> Result<(Option<Routine>, Option<CommandRun>)> {
        let handle = arguments
            .get("name")
            .or_else(|| arguments.get("job"))
            .or_else(|| arguments.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|handle| !handle.is_empty())
            .ok_or_else(|| {
                Error::Tool(
                    "a job needs `name`: the name background gave it (or its routine_run id)"
                        .to_string(),
                )
            })?;
        if handle.starts_with("routine_run:") {
            let run = self
                .schedule
                .command_run(handle)
                .await?
                .ok_or_else(|| Error::Tool(format!("no background job run `{handle}`")))?;
            if !run.name.starts_with("bg-") {
                return Err(Error::Tool(format!(
                    "`{handle}` is not a background job"
                )));
            }
            let routine = self.schedule.routine_by_name(&run.name).await?;
            return Ok((routine, Some(run)));
        }
        let routine = if handle.starts_with("routine:") {
            let routine = self
                .schedule
                .routine_by_id(handle)
                .await?
                .ok_or_else(|| Error::Tool(format!("no background job `{handle}`")))?;
            if !routine.name.starts_with("bg-") {
                return Err(Error::Tool(format!(
                    "`{handle}` is not a background job"
                )));
            }
            Some(routine)
        } else {
            let routine_name = if handle.starts_with("bg-") {
                handle.to_string()
            } else {
                format!("bg-{handle}")
            };
            self.schedule.routine_by_name(&routine_name).await?
        };
        let Some(routine) = routine else {
            return Err(Error::Tool(format!(
                "no background job `{}`",
                bare_name(handle)
            )));
        };
        let run = self.schedule.latest_command_run(&routine.name).await?;
        Ok((Some(routine), run))
    }

    /// `job_output`: how a job is doing, and its stored output tail.
    async fn job_output(&self, arguments: &Value) -> Result<Value> {
        let (routine, run) = self.resolve_job(arguments).await?;
        let Some(run) = run else {
            // Armed but not yet fired (the clock ticks about once a
            // second): say so plainly rather than inventing output.
            let name = routine
                .as_ref()
                .map_or_else(|| "the job".to_string(), |r| bare_name(&r.name).to_string());
            return Ok(Value::String(format!(
                "Job {name} has not started yet. job_output reads a job once it runs; jobs lists it when it does."
            )));
        };
        let n = arguments
            .get("n")
            .and_then(Value::as_u64)
            .unwrap_or(40)
            .clamp(1, 40) as usize;
        let started = run
            .started_at
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| "unknown".to_string());
        let mut lines = vec![format!(
            "{} [{}] run {}\nCommand: {}\nStarted: {started}",
            bare_name(&run.name),
            job_state(&run),
            run.id,
            run.command.as_deref().unwrap_or_default()
        )];
        if let Some(ended) = run.ended_at {
            lines.push(format!(
                "Ended: {}",
                ended.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ));
        }
        let output = run.output.as_deref().unwrap_or("");
        let kept: Vec<&str> = output.lines().collect();
        if kept.is_empty() {
            lines.push(if run.result == "running" {
                "(still running — its output tail is kept when it ends)".to_string()
            } else {
                "(no output)".to_string()
            });
        } else {
            let tail = &kept[kept.len().saturating_sub(n)..];
            lines.extend(tail.iter().map(|line| format!("  {line}")));
        }
        Ok(Value::String(lines.join("\n")))
    }

    /// `job_stop`: end a running job through the runner's stop signal —
    /// the same process-group kill its timeout uses — and report how its
    /// row settled. A job not executing in this process (another
    /// process's run, or no registry wired) is refused out loud: it keeps
    /// running, and pretending it stopped would leave the caller believing
    /// a thing is ended that is not. A job armed but not yet fired is
    /// held so the clock never starts it. A job stopped by hand wakes no
    /// one (the clock suppresses that run's wake).
    async fn job_stop(&self, arguments: &Value) -> Result<Value> {
        let (routine, run) = self.resolve_job(arguments).await?;
        let Some(run) = run else {
            let Some(routine) = routine else {
                return Err(Error::Tool("no such background job".to_string()));
            };
            let bare = bare_name(&routine.name).to_string();
            self.schedule
                .set_routine(&RoutineSchedule {
                    name: routine.name.clone(),
                    place: routine.place.clone(),
                    command: routine.command.clone(),
                    timeout_ms: routine.timeout_ms,
                    profile: routine.profile.clone(),
                    enabled: false,
                    next_at: None,
                    ..Default::default()
                })
                .await?;
            return Ok(Value::String(format!(
                "Job {bare} had not started yet; it is held now and will not run."
            )));
        };
        let bare = bare_name(&run.name).to_string();
        if run.result != "running" {
            let last = last_output_line(&run).unwrap_or("(no output)");
            return Ok(Value::String(format!(
                "Job {bare} already ended [{}] (run {}); nothing was stopped.\n{last}",
                job_state(&run),
                run.id
            )));
        }
        let Some(commands) = &self.commands else {
            return Err(Error::Tool(format!(
                "job {bare} is running (run {}) but no command registry is wired to these tools, so it cannot be stopped from here; it keeps running until its timeout or exit",
                run.id
            )));
        };
        if !commands.request_stop(&run.id) {
            return Err(Error::Tool(format!(
                "job {bare} is listed running (run {}) but no such process runs in this process, so it cannot be stopped from here; it keeps running until its timeout or exit — jobs shows its state",
                run.id
            )));
        }
        // The runner kills the process group and settles the row itself;
        // this only waits to report that settlement truthfully (the
        // runner's own halt bound is seconds, so this is a short wait).
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if let Some(settled) = self.schedule.command_run(&run.id).await?
                && settled.result != "running"
            {
                let last = settled
                    .output
                    .as_deref()
                    .and_then(|output| output.lines().next_back())
                    .unwrap_or("(no output)");
                return Ok(Value::String(format!(
                    "Stopped job {bare} (run {}): settled as {}.\n{last}",
                    run.id, settled.result
                )));
            }
        }
        Ok(Value::String(format!(
            "Stop signalled for job {bare} (run {}); its row has not settled yet — jobs shows whether it has ended.",
            run.id
        )))
    }

    /// `routine`: add, list or remove.
    async fn routine(&self, arguments: &Value) -> Result<Value> {
        let action = text(arguments, "action")?;
        match action {
            "list" => {
                let routines = self.schedule.routines().await?;
                if routines.is_empty() {
                    return Ok(Value::String("No routines.".into()));
                }
                let lines: Vec<String> = routines
                    .iter()
                    .map(|routine| {
                        let when = routine
                            .next_at
                            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                            .unwrap_or_else(|| "not scheduled".to_string());
                        let every = routine
                            .every_ms
                            .map(|every| format!(" every {}s", every / 1000))
                            .or_else(|| routine.cron.clone().map(|cron| format!(" cron {cron}")))
                            .unwrap_or_default();
                        let held = if routine.enabled { "" } else { " (held)" };
                        let profile = routine
                            .profile
                            .as_deref()
                            .map(|profile| format!(" profile {profile}"))
                            .unwrap_or_default();
                        let work = if let Some(command) = &routine.command {
                            format!("runs {command:?} (timeout {}ms)", routine.timeout_ms)
                        } else if let Some(brief) = &routine.brief {
                            format!("starts a task: {brief}")
                        } else {
                            routine.note.clone().unwrap_or_default()
                        };
                        format!(
                            "- {name}{held}{every}{profile}, next {when}, at {place}: {work}",
                            name = routine.name,
                            place = routine.place.as_deref().unwrap_or("(no place)"),
                        )
                    })
                    .collect();
                Ok(Value::String(lines.join("\n")))
            }
            "remove" => {
                let name = text(arguments, "name")?;
                // Read before deleting: the trigger stops by id, and a gone
                // row cannot say which holder was its mirror.
                let id = self
                    .schedule
                    .routines()
                    .await?
                    .into_iter()
                    .find(|routine| routine.name == name)
                    .map(|routine| routine.id);
                let was = self.schedule.remove_routine(name).await?;
                if was
                    && let (Some(trigger), Some(id)) = (&self.trigger, id)
                    && let Err(error) = trigger.disarm(&id).await
                {
                    tracing::warn!(%error, routine = %name, "a routine was removed but its schedule was not stopped");
                }
                Ok(Value::String(if was {
                    format!("Removed routine {name}.")
                } else {
                    format!("No routine named {name}.")
                }))
            }
            "add" => {
                let name = text(arguments, "name")?;
                if !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
                {
                    return Err(Error::Tool(
                        "a routine's name is letters, digits, - and _".to_string(),
                    ));
                }
                // place is required only where a firing wakes one (a note);
                // a command keeps its output on its run row and a brief
                // without a place starts an ephemeral child session.
                let place = arguments
                    .get("place")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|place| !place.is_empty())
                    .map(str::to_string);
                // Accepted for any kind and stored as given (0027); it is
                // applied at fire time only where the firing starts model
                // work, and an unconfigured name falls back to the default
                // there rather than refusing the routine here.
                let profile = arguments
                    .get("profile")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|profile| !profile.is_empty())
                    .map(str::to_string);
                // `child` is the accepted alias for the payload `brief` carries here.
                let brief = arguments
                    .get("brief")
                    .or_else(|| arguments.get("child"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|brief| !brief.is_empty())
                    .map(str::to_string);
                // The work: the `--run` payload (here `command`, as the row names
                // it, with `run` kept as its alias), validated before
                // anything is armed, as cron is. A command and a brief are
                // two different firings; giving both is a mistake to name,
                // not a precedence to guess.
                let command_arg = arguments.get("command").or_else(|| arguments.get("run"));
                let command = match command_arg {
                    None => None,
                    Some(value) => {
                        let command = value
                            .as_str()
                            .map(str::trim)
                            .filter(|command| !command.is_empty())
                            .ok_or_else(|| Error::Tool("command is empty".to_string()))?;
                        Some(command.to_string())
                    }
                };
                if command.is_some() && brief.is_some() {
                    return Err(Error::Tool(
                        "a routine runs a command or starts a child with brief/child, not both"
                            .to_string(),
                    ));
                }
                let enabled = arguments
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                // `timeout`: with a command, how long a run may take (the
                // `--timeout is for --run`, default 10m). Without one it is
                // the one-shot timing — fire once after this long — which
                // `after`/`in` say directly.
                let timeout = match arguments.get("timeout") {
                    None => None,
                    Some(Value::Number(ms)) => ms.as_i64().filter(|ms| *ms > 0).map(TimeDelta::milliseconds),
                    Some(_) => Some(asked(text(arguments, "timeout")?)?),
                };
                if arguments.get("timeout").is_some() && timeout.is_none() {
                    return Err(Error::Tool("timeout must be more than 0".to_string()));
                }
                // Exactly one payload, as the store requires: a note given
                // beside a command or a brief is refused here, where the
                // model can fix it, rather than kept on the row and ignored.
                let note = arguments
                    .get("note")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|note| !note.is_empty())
                    .map(str::to_string);
                if note.is_some() && (brief.is_some() || command.is_some()) {
                    return Err(Error::Tool(
                        "a routine carries exactly one of note, brief/child or command/run"
                            .to_string(),
                    ));
                }
                if note.is_none() && brief.is_none() && command.is_none() {
                    return Err(Error::Tool(
                        "a routine needs exactly one of note, brief/child or command/run"
                            .to_string(),
                    ));
                }
                if note.is_some() && place.is_none() {
                    return Err(Error::Tool(
                        "a note routine needs place: the conversation it wakes".to_string(),
                    ));
                }
                let timeout_ms = if command.is_some() {
                    timeout.map_or(DEFAULT_TIMEOUT_MS, |limit| limit.num_milliseconds())
                } else {
                    0
                };
                let now = Utc::now();
                // The timing: every, cron, or once after a duration (`after`,
                // `in`, or a bare `timeout` with no command). Exactly one,
                // validated before arming like the cron expression is.
                let after_arg = arguments.get("after").or_else(|| arguments.get("in")).or_else(|| {
                    if command.is_none() {
                        arguments.get("timeout")
                    } else {
                        None
                    }
                });
                let timings = [
                    arguments.get("every").is_some(),
                    arguments.get("cron").is_some(),
                    after_arg.is_some(),
                ];
                if timings.iter().filter(|present| **present).count() > 1 {
                    return Err(Error::Tool(
                        "a routine repeats by every or by cron, not both — or fires once after a duration"
                            .to_string(),
                    ));
                }
                let (every_ms, cron, tz, when, how) =
                    match (arguments.get("every"), arguments.get("cron"), after_arg) {
                        (None, None, None) => {
                            return Err(Error::Tool(
                                "a routine needs every (90s, 30m, 2h, 1d), a cron expression, or after (90s, 30m, 2h, 1d) to fire once"
                                    .to_string(),
                            ));
                        }
                        // Unreachable: the timings count above already refused
                        // more than one of every/cron/after. Named so the match
                        // is exhaustive without a wildcard hiding a new shape.
                        (Some(_), Some(_), None) => {
                            return Err(Error::Tool(
                                "a routine repeats by every or by cron, not both — or fires once after a duration"
                                    .to_string(),
                            ));
                        }
                        (_, _, Some(after_value)) => {
                            let after = match after_value {
                                Value::Number(ms) => ms
                                    .as_i64()
                                    .filter(|ms| *ms > 0)
                                    .map(TimeDelta::milliseconds)
                                    .ok_or_else(|| Error::Tool("after must be more than 0".to_string()))?,
                                _ => asked(after_value.as_str().unwrap_or_default())?,
                            };
                            if after.num_milliseconds() <= 0 {
                                return Err(Error::Tool("after must be more than 0".to_string()));
                            }
                            let label_owned;
                            let label = match after_value.as_str() {
                                Some(text) => text,
                                None => {
                                    label_owned = format!("{}ms", after.num_milliseconds());
                                    &label_owned
                                }
                            };
                            (
                                None,
                                None,
                                None,
                                now + after,
                                format!("once after {label}"),
                            )
                        }
                        (Some(_), None, None) => {
                            let every = asked(text(arguments, "every")?)?;
                            if every.num_milliseconds() < SHORTEST_MS {
                                return Err(Error::Tool(format!(
                                    "a routine repeats no faster than {}s",
                                    SHORTEST_MS / 1000
                                )));
                            }
                            let next = now + every;
                            (
                                Some(every.num_milliseconds()),
                                None,
                                None,
                                next,
                                format!("every {}", text(arguments, "every")?),
                            )
                        }
                        (None, Some(_), None) => {
                            let expression = text(arguments, "cron")?;
                            let parsed = crate::cron::Cron::parse(expression)
                                .map_err(Error::Tool)?;
                            let tz = arguments
                                .get("tz")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|zone| !zone.is_empty());
                            if let Some(zone) = tz
                                && let Some(problem) = crate::cron::zone_problem(zone)
                            {
                                return Err(Error::Tool(problem));
                            }
                            let next = parsed
                                .next_after(now, tz)
                                .ok_or_else(|| {
                                    Error::Tool(format!(
                                        "cron `{expression}`: its time never comes"
                                    ))
                                })?;
                            (
                                None,
                                Some(expression),
                                tz.map(str::to_string),
                                next,
                                match tz {
                                    Some(zone) => format!("cron \"{expression}\" in {zone}"),
                                    None => format!("cron \"{expression}\""),
                                },
                            )
                        }
                    };
                let schedule = RoutineSchedule {
                    name: name.to_string(),
                    place,
                    every_ms,
                    cron: cron.map(str::to_string),
                    tz,
                    note,
                    brief,
                    command,
                    timeout_ms,
                    enabled,
                    profile,
                    next_at: Some(when),
                };
                let routine = self.schedule.set_routine(&schedule).await?;
                if let Some(trigger) = &self.trigger
                    && schedule.cron.is_some()
                    && schedule.enabled
                {
                    // The row just written, re-read by id so the mirror
                    // carries exactly what the store holds, next_at included.
                    match self.schedule.routine_by_id(&routine).await {
                        Ok(Some(row)) => {
                            if let Err(error) = trigger.arm(&row).await {
                                tracing::warn!(%error, routine = %name, "a new cron routine's schedule was not published; the clock will retry");
                            }
                        }
                        Ok(None) => tracing::warn!(routine = %name, "a new cron routine could not be re-read to mirror it"),
                        Err(error) => tracing::warn!(%error, routine = %name, "a new cron routine could not be re-read to mirror it"),
                    }
                }
                Ok(Value::String(format!(
                    "Set {routine} ({name}): {how}, next {}.",
                    when.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                )))
            }
            other => Err(Error::Tool(format!(
                "action is add, list or remove; `{other}` is not"
            ))),
        }
    }
}

#[async_trait]
impl ToolHost for WakeTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.tools.definitions().await?;
        definitions.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        definitions.extend(WakeTools::definitions(self));
        Ok(definitions)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        match name {
            "wake" => self.wake(arguments).await,
            "routine" => self.routine(arguments).await,
            "background" => self.background(arguments).await,
            "jobs" => self.jobs().await,
            "job_output" => self.job_output(arguments).await,
            "job_stop" => self.job_stop(arguments).await,
            other => self.tools.execute(other, arguments).await,
        }
    }
}

/// `name` from `arguments`, or why it is missing.
fn text<'a>(arguments: &'a Value, name: &str) -> Result<&'a str> {
    arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| Error::Tool(format!("{name} is required")))
}

/// A duration as a person writes it, refused as a tool error so the model is told what it got
/// wrong rather than the turn failing.
fn asked(text: &str) -> Result<TimeDelta> {
    crate::duration::parse(text).map_err(Error::Tool)
}

/// A job's bare name: its routine name without the `bg-` prefix every
/// background routine carries (and only those the job tools touch).
fn bare_name(name: &str) -> &str {
    name.strip_prefix("bg-").unwrap_or(name)
}

/// How a job run is doing, in a few words: running, its exit code, or how
/// else it ended (timeout, error, stopped).
fn job_state(run: &CommandRun) -> String {
    match run.result.as_str() {
        "running" => "running".to_string(),
        "exit" => run
            .exit_code
            .map_or_else(|| "exit".to_string(), |code| format!("exit {code}")),
        other => other.to_string(),
    }
}

/// The last non-empty line of a run's kept output, trimmed.
fn last_output_line(run: &CommandRun) -> Option<&str> {
    run.output
        .as_deref()
        .and_then(|output| output.lines().rev().find(|line| !line.trim().is_empty()))
        .map(str::trim)
}

/// Whether `name` cannot be a job's: it goes into a routine name beside
/// the `bg-` prefix, so lowercase letters, digits and dashes, starting
/// with a letter or digit, at most 32 characters (pots' job-name rule).
fn job_name_problem(name: &str) -> bool {
    name.is_empty()
        || name.len() > 32
        || !name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// A name from a command: "npm test -- --run" is "npm-test-run", cut at
/// 24 characters. Empty when there is nothing to make one of.
fn slug_of(command: &str) -> String {
    let mut slug = String::new();
    for c in command.chars() {
        if c.is_ascii_alphanumeric() {
            slug.push(c.to_ascii_lowercase());
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
        if slug.len() >= 24 {
            break;
        }
    }
    slug.trim_end_matches('-').to_string()
}

/// One word as one bash word: single-quoted, so bash runs exactly these
/// words and expands nothing in them (the argv shape `background` takes).
fn quote_word(word: &str) -> String {
    format!("'{}'", word.replace('\'', "'\\''"))
}

/// A start time: an ISO 8601 instant, or Unix milliseconds.
fn instant(at: &Value) -> Result<DateTime<Utc>> {
    crate::duration::instant(at).map_err(Error::Tool)
}
