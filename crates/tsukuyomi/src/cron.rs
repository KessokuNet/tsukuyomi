//! Cron expressions: what a routine's `cron` means, and when it fires next.
//!
//! The shape is the one pots takes (`routines.ts`, effect's `Cron.parse`):
//! five fields — minute, hour, day of month, month, day of week — each a
//! list of values, ranges (`1-5`), steps (`*/3`, `8-22/3`) or `*`, with
//! month and weekday names (`jan`, `mon`). Day of month and day of week
//! are ORed when both are restricted, as every cron since Vixie has read
//! them: `0 9 * * 1-5` is weekdays at nine, and `0 0 13 * 5` is the 13th
//! *and* every Friday.
//!
//! A routine's zone is stored with the routine: an IANA name such as
//! `Asia/Tokyo`, or `None` for this machine's zone, read each time it is
//! needed so a change shows at the next start — pots' rule, and the reason
//! a clock change does not shift a routine an hour permanently. `chrono-tz`
//! carries its database in the binary, so the shipped image needs no
//! `tzdata` package for this to work.
//!
//! [`next_after`] is strictly after its argument, like pots' `Cron.next`:
//! a firing that is already due is the caller's to settle, and asking again
//! from the same instant gives the same answer.

use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;

/// One field's allowed values, as a sorted set of integers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    values: Vec<i64>,
}

impl Field {
    fn contains(&self, value: i64) -> bool {
        self.values.binary_search(&value).is_ok()
    }

    /// Whether this field was written as a bare `*` (nothing restricted).
    fn unrestricted(&self, lo: i64, hi: i64) -> bool {
        self.values.len() == (hi - lo + 1) as usize
    }
}

/// A parsed cron expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cron {
    minute: Field,
    hour: Field,
    day_of_month: Field,
    month: Field,
    day_of_week: Field,
}

const MONTHS: &[&str] = &[
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const DAYS: &[&str] = &["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

impl Cron {
    /// Parse `expression` (five fields), or say which field is wrong and why.
    pub fn parse(expression: &str) -> Result<Self, String> {
        let fields: Vec<&str> = expression.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(format!(
                "a cron expression has five fields (minute hour day-of-month month day-of-week), got {}",
                fields.len()
            ));
        }
        Ok(Self {
            minute: parse_field(fields[0], 0, 59, None, "minute")?,
            hour: parse_field(fields[1], 0, 23, None, "hour")?,
            day_of_month: parse_field(fields[2], 1, 31, None, "day of month")?,
            month: parse_field(fields[3], 1, 12, Some(MONTHS), "month")?,
            day_of_week: parse_field(fields[4], 0, 7, Some(DAYS), "day of week")?,
        })
    }

    /// The first time strictly after `after` this expression fires, in the
    /// zone `zone` (`None` is this machine's), as a UTC instant.
    ///
    /// `None` when the expression's time never comes within the search
    /// window (four years and a day, which covers every real calendar:
    /// `0 0 29 2 *` needs the leap day, and the window steps day by day so
    /// a window that includes one finds it).
    pub fn next_after(&self, after: DateTime<Utc>, zone: Option<&str>) -> Option<DateTime<Utc>> {
        let tz = resolve(zone)?;
        let local = after.with_timezone(&tz);
        let start_date = local.date_naive();
        let start_time = local.time();
        for offset in 0..=366 * 4 + 1 {
            let date = start_date.checked_add_days(chrono::Days::new(offset))?;
            if !self.day_matches(date) {
                continue;
            }
            for hour in &self.hour.values {
                for minute in &self.minute.values {
                    let Some(time) = NaiveTime::from_hms_opt(*hour as u32, *minute as u32, 0)
                    else {
                        continue;
                    };
                    if offset == 0 && time <= start_time {
                        continue;
                    }
                    let naive = NaiveDateTime::new(date, time);
                    match tz.from_local_datetime(&naive) {
                        chrono::LocalResult::Single(at) => return Some(at.with_timezone(&Utc)),
                        // A spring-forward gap: the wall time does not exist;
                        // the firing belongs to the first real minute after
                        // it, which the next candidate on the grid will say.
                        chrono::LocalResult::None => continue,
                        // A fall-back overlap: the wall time happens twice.
                        // Fire at the first occurrence, so a routine runs
                        // once and the second hour does not replay it.
                        chrono::LocalResult::Ambiguous(first, _) => {
                            return Some(first.with_timezone(&Utc));
                        }
                    }
                }
            }
        }
        None
    }

    /// Whether `date` is a day this expression fires on.
    fn day_matches(&self, date: NaiveDate) -> bool {
        if !self.month.contains(date.month() as i64) {
            return false;
        }
        let dom_restricted = !self.day_of_month.unrestricted(1, 31);
        let dow_restricted = !self.day_of_week.unrestricted(0, 6);
        let dom = self.day_of_month.contains(date.day() as i64);
        // `%w` numbering: Sunday is 0, as cron writes it (`7` also Sunday).
        let dow = self.day_of_week.contains(date.weekday().num_days_from_sunday() as i64);
        match (dom_restricted, dow_restricted) {
            (true, true) => dom || dow,
            (true, false) => dom,
            (false, true) => dow,
            (false, false) => true,
        }
    }
}

/// The zone `zone` names, or this machine's when it names none.
///
/// `None` (the argument) is the machine zone; an unparseable name is also
/// `None` here, and callers validate a stored name with [`zone_problem`]
/// before it is ever asked to compute, so a bad name is refused at the
/// `routine` tool rather than silently firing in UTC.
pub fn resolve(zone: Option<&str>) -> Option<Tz> {
    match zone {
        Some(name) => name.parse::<Tz>().ok(),
        None => local_zone().and_then(|name| name.parse::<Tz>().ok()),
    }
}

/// This machine's IANA zone name, when it can be asked.
pub fn local_zone() -> Option<String> {
    iana_time_zone::get_timezone().ok()
}

/// Why `zone` is not a zone a routine may name, or `None` when it is.
pub fn zone_problem(zone: &str) -> Option<String> {
    if zone.parse::<Tz>().is_ok() {
        None
    } else {
        Some(format!("`{zone}` is not an IANA time zone (such as `Asia/Tokyo` or `Europe/Berlin`)"))
    }
}

fn parse_field(
    text: &str,
    lo: i64,
    hi: i64,
    names: Option<&[&str]>,
    what: &str,
) -> Result<Field, String> {
    let mut values: Vec<i64> = Vec::new();
    for part in text.split(',') {
        if part.is_empty() {
            return Err(format!("the {what} field `{text}` has an empty item"));
        }
        let (base, step) = match part.split_once('/') {
            Some((base, step)) => {
                let step: i64 = step
                    .parse()
                    .map_err(|_| format!("the {what} field `{text}`: `{step}` is not a step"))?;
                if step <= 0 {
                    return Err(format!("the {what} field `{text}`: a step is at least 1"));
                }
                (base, step)
            }
            None => (part, 1),
        };
        let (from, to) = if base == "*" {
            (lo, hi)
        } else if let Some((a, b)) = base.split_once('-') {
            (
                value(a, lo, hi, names, what, text)?,
                value(b, lo, hi, names, what, text)?,
            )
        } else {
            let single = value(base, lo, hi, names, what, text)?;
            // `5/2` means `5-<max>/2`, as cron reads it.
            (single, if part.contains('/') { hi } else { single })
        };
        if from > to {
            return Err(format!("the {what} field `{text}`: {from} is after {to}"));
        }
        let mut current = from;
        while current <= to {
            values.push(current);
            current += step;
        }
    }
    values.sort_unstable();
    values.dedup();
    // Day of week accepts 7 as Sunday; fold it onto 0 so matching is one test.
    if what == "day of week" {
        for value in &mut values {
            if *value == 7 {
                *value = 0;
            }
        }
        values.sort_unstable();
        values.dedup();
    }
    if values.is_empty() {
        return Err(format!("the {what} field `{text}` has no values"));
    }
    Ok(Field { values })
}

fn value(
    text: &str,
    lo: i64,
    hi: i64,
    names: Option<&[&str]>,
    what: &str,
    field: &str,
) -> Result<i64, String> {
    if let Ok(number) = text.parse::<i64>() {
        if (lo..=hi).contains(&number) {
            return Ok(number);
        }
        return Err(format!(
            "the {what} field `{field}`: {number} is outside {lo}-{hi}"
        ));
    }
    if let Some(names) = names {
        let lowered = text.to_lowercase();
        if let Some(position) = names.iter().position(|name| *name == lowered) {
            // Months are 1-based in the value set; weekdays already 0-based.
            return Ok(if what == "month" {
                position as i64 + 1
            } else {
                position as i64
            });
        }
    }
    Err(format!("the {what} field `{field}`: `{text}` is not a number{}" , match names {
        Some(_) => " or a name",
        None => "",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().expect("a time")
    }

    #[test]
    fn a_weekday_expression_fires_on_the_next_weekday() {
        let cron = Cron::parse("0 9 * * 1-5").unwrap();
        // Friday 09:00 sharp is not strictly after; next is Monday 09:00 UTC.
        assert_eq!(
            cron.next_after(at("2026-12-11T09:00:00Z"), Some("UTC")),
            Some(at("2026-12-14T09:00:00Z"))
        );
        // Saturday morning: Monday.
        assert_eq!(
            cron.next_after(at("2026-12-12T10:00:00Z"), Some("UTC")),
            Some(at("2026-12-14T09:00:00Z"))
        );
    }

    #[test]
    fn the_zone_decides_the_wall_clock() {
        let cron = Cron::parse("0 9 * * *").unwrap();
        // 09:00 in Tokyo is 00:00 UTC; asked at 00:00 UTC (09:00 Tokyo) the
        // next firing is tomorrow's.
        assert_eq!(
            cron.next_after(at("2026-12-11T00:00:00Z"), Some("Asia/Tokyo")),
            Some(at("2026-12-12T00:00:00Z"))
        );
        // Asked just before, the same morning fires.
        assert_eq!(
            cron.next_after(at("2026-12-10T23:59:00Z"), Some("Asia/Tokyo")),
            Some(at("2026-12-11T00:00:00Z"))
        );
    }

    #[test]
    fn a_stepped_and_ranged_expression() {
        let cron = Cron::parse("0 8-22/3 * * *").unwrap();
        assert_eq!(
            cron.next_after(at("2026-12-11T09:30:00Z"), Some("UTC")),
            Some(at("2026-12-11T11:00:00Z"))
        );
        assert_eq!(
            cron.next_after(at("2026-12-11T22:00:00Z"), Some("UTC")),
            Some(at("2026-12-12T08:00:00Z"))
        );
    }

    #[test]
    fn day_of_month_and_day_of_week_are_ored_when_both_are_given() {
        let cron = Cron::parse("0 0 13 * 5").unwrap();
        // After Thursday 2026-12-10: Friday the 11th (rated by weekday)
        // fires before Sunday the 13th (by month day).
        assert_eq!(
            cron.next_after(at("2026-12-10T01:00:00Z"), Some("UTC")),
            Some(at("2026-12-11T00:00:00Z"))
        );
        // And only day-of-month given: the 13th alone.
        let only_dom = Cron::parse("0 0 13 * *").unwrap();
        assert_eq!(
            only_dom.next_after(at("2026-12-10T01:00:00Z"), Some("UTC")),
            Some(at("2026-12-13T00:00:00Z"))
        );
    }

    #[test]
    fn names_and_sunday_seven_read_as_the_same_day() {
        let by_name = Cron::parse("30 6 * jan mon").unwrap();
        assert_eq!(
            by_name.next_after(at("2026-12-11T00:00:00Z"), Some("UTC")),
            Some(at("2027-01-04T06:30:00Z"))
        );
        let seven = Cron::parse("0 12 * * 7").unwrap();
        let zero = Cron::parse("0 12 * * 0").unwrap();
        assert_eq!(seven.day_of_week, zero.day_of_week);
    }

    #[test]
    fn a_leap_day_expression_finds_the_leap_year() {
        let cron = Cron::parse("0 2 29 2 *").unwrap();
        assert_eq!(
            cron.next_after(at("2027-03-01T00:00:00Z"), Some("UTC")),
            Some(at("2028-02-29T02:00:00Z"))
        );
    }

    #[test]
    fn a_time_that_never_comes_has_no_next() {
        // 31 February is not a day in any year.
        let cron = Cron::parse("0 0 31 2 *").unwrap();
        assert_eq!(cron.next_after(at("2026-12-11T00:00:00Z"), Some("UTC")), None);
    }

    #[test]
    fn a_bad_expression_says_which_field() {
        assert!(Cron::parse("0 9 * *").unwrap_err().contains("five fields"));
        assert!(Cron::parse("61 9 * * *").unwrap_err().contains("minute"));
        assert!(Cron::parse("0 9 * foo *").unwrap_err().contains("month"));
        assert!(Cron::parse("0 9 * * 8").unwrap_err().contains("day of week"));
        assert!(Cron::parse("0 9 10-5 * *").unwrap_err().contains("is after"));
        assert!(Cron::parse("*/0 9 * * *").unwrap_err().contains("at least 1"));
    }

    #[test]
    fn an_unknown_zone_is_named() {
        assert!(zone_problem("Mars/Olympus").is_some());
        assert!(zone_problem("Asia/Tokyo").is_none());
        assert!(zone_problem("UTC").is_none());
    }
}
