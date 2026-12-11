//! Durations and instants as a person writes them: `90s`, `30m`, `2h`, `1d`.
//!
//! One parser, used by the `wake` tool and by the configuration, so `[memory].extract_every`
//! and `wake { in: "30m" }` cannot drift apart.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;

/// How long `text` says: `90s`, `30m`, `2h`, `1d`, `2500ms`, or plain milliseconds.
pub fn parse(text: &str) -> Result<TimeDelta, String> {
    let text = text.trim();
    let (number, unit) = match text.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((at, _)) => text.split_at(at),
        None => (text, ""),
    };
    let number: i64 = number
        .parse()
        .map_err(|_| format!("`{text}` is not a duration; write 90s, 30m, 2h or 1d"))?;
    let unit = match unit.trim() {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        other => return Err(format!("`{other}` is not a duration unit; use s, m, h or d")),
    };
    Ok(TimeDelta::milliseconds(number * unit))
}

/// A start time: an ISO 8601 instant, or Unix milliseconds.
pub fn instant(at: &Value) -> Result<DateTime<Utc>, String> {
    if let Some(ms) = at.as_i64() {
        return DateTime::from_timestamp_millis(ms)
            .ok_or_else(|| format!("{ms} is not a time in milliseconds"));
    }
    let text = at
        .as_str()
        .ok_or_else(|| "at is an ISO time or Unix milliseconds".to_string())?;
    DateTime::parse_from_rfc3339(text)
        .map(|at| at.with_timezone(&Utc))
        .map_err(|_| {
            format!("`{text}` is not an ISO time; write 2026-12-11T09:00:00Z, or give in")
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_is_read_the_way_pots_writes_it() {
        assert_eq!(parse("90s").unwrap(), TimeDelta::seconds(90));
        assert_eq!(parse("30m").unwrap(), TimeDelta::minutes(30));
        assert_eq!(parse("2h").unwrap(), TimeDelta::hours(2));
        assert_eq!(parse("1d").unwrap(), TimeDelta::days(1));
        assert_eq!(parse("2500ms").unwrap(), TimeDelta::milliseconds(2_500));
        assert_eq!(parse("1500").unwrap(), TimeDelta::milliseconds(1_500));
        assert!(parse("soon").is_err());
        assert!(parse("5w").is_err());
    }

    #[test]
    fn a_start_time_is_an_iso_instant_or_unix_milliseconds() {
        assert_eq!(
            instant(&serde_json::json!("2026-12-11T09:00:00Z")).unwrap(),
            "2026-12-11T09:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(
            instant(&serde_json::json!(1_800_000_000_000i64)).unwrap(),
            DateTime::from_timestamp_millis(1_800_000_000_000).unwrap()
        );
        assert!(instant(&serde_json::json!("tomorrow")).is_err());
    }
}
