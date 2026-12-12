//! Timers and routines as tools: what the agent arms, lists and disarms.
//!
//! Pots' `pots__wake` and `pots__routine` in shape, because the arguments are the part a model
//! has seen before: `in`/`at`/`note`/`id`/`list`/`cancel` for a wake, and an `action` with a
//! name for a routine. What differs is that these take a `place`, because tsukuyomi's tools are
//! context-free — the model copies the address it is answering in, exactly as it does for
//! `send`.
//!
//! Nothing here runs a turn. A timer writes a row; the clock (`clock.rs`) turns what came due
//! into a wake and hands it to the hub.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::schedule::{RoutineSchedule, Schedule};

use crate::scheduler::CronTrigger;

/// How far ahead a timer may be armed: a year. Past that a delay is almost certainly a bug
/// (a unit mix-up), and the row would outlive the reason for it.
const LONGEST: TimeDelta = TimeDelta::days(365);
/// How many a routine may repeat by: one second. Anything shorter is a spin, not a schedule.
const SHORTEST_MS: i64 = 1_000;

/// The `wake` and `routine` tools, beside every tool `tools` serves.
pub struct WakeTools {
    schedule: Schedule,
    tools: Arc<dyn ToolHost>,
    /// Where cron schedules are mirrored when the backend is `nats`; the
    /// clock reconciles any publish this misses.
    trigger: Option<Arc<dyn CronTrigger>>,
}

impl WakeTools {
    /// The timetable tools over `schedule`, beside `tools`.
    pub fn new(schedule: Schedule, tools: Arc<dyn ToolHost>) -> Self {
        Self {
            schedule,
            tools,
            trigger: None,
        }
    }

    /// The same tools, mirroring cron routines into `trigger` as they are
    /// armed and removed. A mirror that fails is logged: the row is the
    /// intent and the clock's reconcile republishes it.
    pub fn with_trigger(mut self, trigger: Arc<dyn CronTrigger>) -> Self {
        self.trigger = Some(trigger);
        self
    }

    /// The names this host answers itself.
    const NAMES: [&'static str; 2] = ["wake", "routine"];

    /// The two tools, as the model sees them.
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
                "Add, list or remove a routine: a wake that comes back on its own. action is \
                 add, list or remove. add takes name (letters, digits, - and _), place (the \
                 conversation it wakes, as an address), every (90s, 30m, 2h, 1d) or cron (a five-field expression \"0 9 * * 1-5\", with an optional tz naming an IANA zone such as Asia/Tokyo; without one it fires in this machine's zone) and note (what \
                 it says). remove takes name. Listing answers every routine with its next time.",
                object(
                    json!({
                        "action": { "type": "string", "enum": ["add", "list", "remove"] },
                        "name": { "type": "string" },
                        "place": { "type": "string" },
                        "every": { "type": "string" },
                        "cron": { "type": "string" },
                        "tz": { "type": "string" },
                        "note": { "type": "string" }
                    }),
                    &["action"],
                ),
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
                        format!(
                            "- {}{every}, next {when}, at {}: {}",
                            routine.name,
                            routine.place.as_deref().unwrap_or("(no place)"),
                            routine.note.as_deref().unwrap_or("")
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
                let place = text(arguments, "place")?;
                let note = text(arguments, "note")?;
                let now = Utc::now();
                let (every_ms, cron, tz, when, how) =
                    match (arguments.get("every"), arguments.get("cron")) {
                        (Some(_), Some(_)) => {
                            return Err(Error::Tool(
                                "a routine repeats by every or by cron, not both"
                                    .to_string(),
                            ));
                        }
                        (None, None) => {
                            return Err(Error::Tool(
                                "a routine needs every (90s, 30m, 2h, 1d) or a cron expression"
                                    .to_string(),
                            ));
                        }
                        (Some(_), None) => {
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
                        (None, Some(_)) => {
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
                    place: Some(place.to_string()),
                    every_ms,
                    cron: cron.map(str::to_string),
                    tz,
                    note: Some(note.to_string()),
                    next_at: Some(when),
                };
                let routine = self.schedule.set_routine(&schedule).await?;
                if let Some(trigger) = &self.trigger
                    && schedule.cron.is_some()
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

/// A start time: an ISO 8601 instant, or Unix milliseconds.
fn instant(at: &Value) -> Result<DateTime<Utc>> {
    crate::duration::instant(at).map_err(Error::Tool)
}
