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
use tsukuyomi_store::schedule::Schedule;

/// How far ahead a timer may be armed: a year. Past that a delay is almost certainly a bug
/// (a unit mix-up), and the row would outlive the reason for it.
const LONGEST: TimeDelta = TimeDelta::days(365);
/// How many a routine may repeat by: one second. Anything shorter is a spin, not a schedule.
const SHORTEST_MS: i64 = 1_000;

/// The `wake` and `routine` tools, beside every tool `tools` serves.
pub struct WakeTools {
    schedule: Schedule,
    tools: Arc<dyn ToolHost>,
}

impl WakeTools {
    /// The timetable tools over `schedule`, beside `tools`.
    pub fn new(schedule: Schedule, tools: Arc<dyn ToolHost>) -> Self {
        Self { schedule, tools }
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
                 conversation it wakes, as an address), every (90s, 30m, 2h, 1d) and note (what \
                 it says). remove takes name. Listing answers every routine with its next time.",
                object(
                    json!({
                        "action": { "type": "string", "enum": ["add", "list", "remove"] },
                        "name": { "type": "string" },
                        "place": { "type": "string" },
                        "every": { "type": "string" },
                        "cron": { "type": "string" },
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
            (Some(after), _) => now + duration(after)?,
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
        Ok(Value::String(format!(
            "Armed {timer} for {}.",
            due.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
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
                let was = self.schedule.remove_routine(name).await?;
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
                if arguments.get("cron").is_some() {
                    return Err(Error::Tool(
                        "cron routines are not built yet; give every (90s, 30m, 2h, 1d)"
                            .to_string(),
                    ));
                }
                let place = text(arguments, "place")?;
                let every = duration(text(arguments, "every")?)?;
                if every.num_milliseconds() < SHORTEST_MS {
                    return Err(Error::Tool(format!(
                        "a routine repeats no faster than {}s",
                        SHORTEST_MS / 1000
                    )));
                }
                let note = text(arguments, "note")?;
                let next = Utc::now() + every;
                let routine = self
                    .schedule
                    .set_routine(
                        name,
                        Some(place),
                        Some(every.num_milliseconds()),
                        None,
                        Some(note),
                        Some(next),
                    )
                    .await?;
                Ok(Value::String(format!(
                    "Set {routine} ({name}): every {}, next {}.",
                    text(arguments, "every")?,
                    next.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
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

/// A duration as pots writes it: `90s`, `30m`, `2h`, `1d`, or plain milliseconds.
fn duration(text: &str) -> Result<TimeDelta> {
    let text = text.trim();
    let (number, unit) = match text.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((at, _)) => text.split_at(at),
        None => (text, ""),
    };
    let number: i64 = number.parse().map_err(|_| {
        Error::Tool(format!(
            "`{text}` is not a duration; write 90s, 30m, 2h or 1d"
        ))
    })?;
    let unit = match unit.trim() {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        other => {
            return Err(Error::Tool(format!(
                "`{other}` is not a duration unit; use s, m, h or d"
            )));
        }
    };
    Ok(TimeDelta::milliseconds(number * unit))
}

/// A start time: an ISO 8601 instant, or Unix milliseconds.
fn instant(at: &Value) -> Result<DateTime<Utc>> {
    if let Some(ms) = at.as_i64() {
        return DateTime::from_timestamp_millis(ms)
            .ok_or_else(|| Error::Tool(format!("{ms} is not a time in milliseconds")));
    }
    let text = at
        .as_str()
        .ok_or_else(|| Error::Tool("at is an ISO time or Unix milliseconds".to_string()))?;
    DateTime::parse_from_rfc3339(text)
        .map(|at| at.with_timezone(&Utc))
        .map_err(|_| {
            Error::Tool(format!(
                "`{text}` is not an ISO time; write 2026-12-11T09:00:00Z, or give in"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_is_read_the_way_pots_writes_it() {
        assert_eq!(duration("90s").unwrap(), TimeDelta::seconds(90));
        assert_eq!(duration("30m").unwrap(), TimeDelta::minutes(30));
        assert_eq!(duration("2h").unwrap(), TimeDelta::hours(2));
        assert_eq!(duration("1d").unwrap(), TimeDelta::days(1));
        assert_eq!(duration("2500ms").unwrap(), TimeDelta::milliseconds(2_500));
        assert_eq!(duration("1500").unwrap(), TimeDelta::milliseconds(1_500));
        assert!(duration("soon").is_err());
        assert!(duration("5w").is_err());
    }

    #[test]
    fn a_start_time_is_an_iso_instant_or_unix_milliseconds() {
        assert_eq!(
            instant(&json!("2026-12-11T09:00:00Z")).unwrap(),
            "2026-12-11T09:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(
            instant(&json!(1_800_000_000_000i64)).unwrap(),
            DateTime::from_timestamp_millis(1_800_000_000_000).unwrap()
        );
        assert!(instant(&json!("tomorrow")).is_err());
    }
}
