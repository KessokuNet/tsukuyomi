//! Cron triggers: who computes when a cron routine fires.
//!
//! The routine row in SurrealDB is the intent either way — expression, zone,
//! place, note. What `[bus].scheduler_backend` chooses is the *timing*:
//!
//! * `nats` — one JetStream MessageScheduler holder per cron routine on its
//!   own subject in the `TSUKUYOMI_SCHEDULES` stream (ADR-51). The server
//!   computes fires, survives its own restarts, and stamps
//!   `Nats-Schedule-Next` on each one; the clock mirrors that into the
//!   routine row's `next_at` and turns fresh fires into wakes. A fire the
//!   consumer finds more than [`STALE_AFTER`] old is settled, not woken —
//!   the same missed-while-down rule the db clock has always had — and the
//!   holder's generated messages carry `Nats-Schedule-TTL: 60s` so a stale
//!   fire cannot sit in the stream either. Publishing a new holder on the
//!   routine's subject replaces the old one (the server rollups it); purging
//!   the subject stops the schedule. Needs NATS 2.14+ for time-zoned cron.
//! * `db_poll` — no trigger at all: [`crate::clock`] polls due routines and
//!   computes next fires in-process (`crate::cron`), as it always has. This
//!   is the fallback for a bus that cannot schedule.
//!
//! Interval routines are not this module's business: they poll in both
//! shapes, because `@every` would need the same mirror-and-consume machinery
//! for a timing the database already computes exactly. One-shot timers are
//! likewise untouched.
//!
//! A failed publish never fails the tool call that armed the routine: the
//! row is the intent, the holder is its mirror, and the clock reconciles
//! (republishes every cron routine's holder on each tick until the server
//! accepts it). A bot whose bus is down still keeps its routines; they
//! simply do not fire until the bus is back and the next reconcile lands.

use std::sync::Arc;
use std::time::Duration;

use nats::jetstream::consumer::pull;
use nats::jetstream::stream::{Config as StreamConfig, RetentionPolicy, StorageType};
use nats::{HeaderMap, HeaderValue};
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use tsukuyomi_store::schedule::Routine;

/// The stream holders and their fires live in, one per bot process's bus.
pub const STREAM: &str = "TSUKUYOMI_SCHEDULES";
/// The durable consumer that reads fires off the wakes subject.
pub const CONSUMER: &str = "tsukuyomi-cron-fires";
/// How stale a fire may be and still wake the bot: the same minute
/// `crate::clock::LATE` settles by, so both backends agree on what
/// "missed while down" means.
pub const STALE_AFTER: TimeDelta = TimeDelta::seconds(60);

/// A routine's schedule subject: its id, stable across a rename, so
/// replacing a routine republishes the same holder instead of leaking a
/// second schedule under the new name.
pub fn schedule_subject(routine_id: &str) -> String {
    format!("schedules.routine.{routine_id}")
}

/// Where a routine's fires land: one wake subject per routine, so a fire
/// names its routine without a lookup, and the consumer's filter is one
/// pattern.
pub fn wake_subject(routine_id: &str) -> String {
    format!("wakes.routine.{routine_id}")
}

/// The `Nats-Schedule` value for a five-field expression: the server's
/// cron is six-field (seconds first), and a routine fires on the minute.
pub fn nats_schedule(expression: &str) -> String {
    format!("0 {expression}")
}

/// One cron routine's trigger, mirrored into another timing engine.
///
/// Implementations are best-effort mirrors of the SurrealDB row: `arm`
/// publishes (or replaces) the holder, `disarm` removes it. Errors are
/// returned for the caller's log line, never to fail arming the routine.
#[async_trait]
pub trait CronTrigger: Send + Sync {
    /// Mirror `routine`'s schedule into the timing engine.
    async fn arm(&self, routine: &Routine) -> Result<(), String>;

    /// Take `routine_id`'s schedule out of the timing engine.
    async fn disarm(&self, routine_id: &str) -> Result<(), String>;
}

/// The trigger for `scheduler_backend = "db_poll"`: nothing to mirror, the
/// clock polls the rows themselves.
#[derive(Debug, Default)]
pub struct NoTrigger;

#[async_trait]
impl CronTrigger for NoTrigger {
    async fn arm(&self, _routine: &Routine) -> Result<(), String> {
        Ok(())
    }

    async fn disarm(&self, _routine_id: &str) -> Result<(), String> {
        Ok(())
    }
}

/// The JetStream MessageScheduler trigger.
///
/// Holds the stream handle; connecting and creating the stream happen in
/// [`NatsTrigger::connect`], which the bot calls once at start. A routine
/// whose holder cannot be published is retried by the clock's reconcile.
pub struct NatsTrigger {
    jetstream: nats::jetstream::Context,
    stream: nats::jetstream::stream::Stream,
}

impl NatsTrigger {
    /// Connect to the bus at `url` and make sure the schedules stream
    /// exists, allowing message schedules.
    ///
    /// - `Limits` retention: holders must outlive their consumers, and
    ///   acks on the fires subject must never delete a holder (the ADR's
    ///   WorkQueue caveat) — Limits is the configuration the ADR calls
    ///   simplest for exactly this.
    /// - `allow_msg_ttl`: so `Nats-Schedule-TTL` on the holder actually
    ///   TTLs the generated fires.
    /// - Both subject families in one stream, because the ADR requires a
    ///   schedule's target subject to live in the schedule's stream.
    pub async fn connect(url: &str) -> Result<Self, String> {
        let client = nats::connect(url)
            .await
            .map_err(|error| format!("connecting to the bus at {url}: {error}"))?;
        let jetstream = nats::jetstream::new(client);
        let stream = jetstream
            .get_or_create_stream(StreamConfig {
                name: STREAM.to_string(),
                subjects: vec!["schedules.>".to_string(), "wakes.>".to_string()],
                retention: RetentionPolicy::Limits,
                storage: StorageType::File,
                allow_message_ttl: true,
                allow_message_schedules: true,
                ..Default::default()
            })
            .await
            .map_err(|error| format!("the schedules stream {STREAM}: {error}"))?;
        Ok(Self { jetstream, stream })
    }

    /// Publish one message onto a wake subject: how a test hands the
    /// consumer a fire without waiting for a minute boundary. The server
    /// stamps real fires the same way; nothing here schedules anything.
    pub async fn publish_fire(
        &self,
        subject: String,
        headers: HeaderMap,
    ) -> Result<(), String> {
        self.jetstream
            .publish_with_headers(subject.clone(), headers, bytes::Bytes::from_static(b"test fire"))
            .await
            .map_err(|error| format!("publishing a fire to {subject}: {error}"))?
            .await
            .map_err(|error| format!("the server kept a fire to {subject}: {error}"))?;
        Ok(())
    }

    /// The pull consumer that reads fires, created if missing.
    ///
    /// Durable and filtered to the wakes subject, so a fire that lands
    /// while the bot is down is still there at the next start — where the
    /// staleness rule settles it instead of waking on it.
    pub async fn fires(
        &self,
    ) -> Result<nats::jetstream::consumer::Consumer<pull::Config>, String> {
        self.stream
            .get_or_create_consumer(
                CONSUMER,
                pull::Config {
                    durable_name: Some(CONSUMER.to_string()),
                    filter_subject: "wakes.>".to_string(),
                    ack_wait: Duration::from_secs(120),
                    max_ack_pending: 1,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("the fires consumer {CONSUMER}: {error}"))
    }
}

#[async_trait]
impl CronTrigger for NatsTrigger {
    /// Publish (or republish) the holder for `routine`.
    ///
    /// The body is the wake text the fire will carry; the headers carry the
    /// identity the consumer needs without a database round-trip per fire,
    /// and `X-Place` so a fire can be routed even if the row was edited
    /// since. The schedule itself is the server's now: expression and zone
    /// travel in headers, computed by NATS 2.14+ (an older server rejects
    /// the zone header and the publish fails loudly here rather than firing
    /// at the wrong hour).
    async fn arm(&self, routine: &Routine) -> Result<(), String> {
        let Some(expression) = &routine.cron else {
            return Ok(());
        };
        let (Some(place), Some(note)) = (&routine.place, &routine.note) else {
            return Ok(());
        };
        let mut headers = HeaderMap::new();
        let mut put = |name: &str, value: &str| {
            headers.insert(name, HeaderValue::from(value));
        };
        put("Nats-Schedule", &nats_schedule(expression));
        let zone = routine
            .tz
            .as_deref()
            .unwrap_or("Local");
        put("Nats-Schedule-Time-Zone", zone);
        put("Nats-Schedule-Target", &wake_subject(&routine.id));
        put("Nats-Schedule-TTL", "60s");
        put("X-Routine-Id", &routine.id);
        put("X-Routine-Name", &routine.name);
        put("X-Place", place);
        self.jetstream
            .publish_with_headers(
                schedule_subject(&routine.id),
                headers,
                bytes::Bytes::from(note.clone()),
            )
            .await
            .map_err(|error| format!("publishing {}'s schedule: {error}", routine.name))?
            .await
            .map_err(|error| format!("the server kept {}'s schedule: {error}", routine.name))?;
        Ok(())
    }

    /// Purge the routine's schedule subject: deleting the last message on
    /// it stops the schedule (the ADR's basic stop).
    async fn disarm(&self, routine_id: &str) -> Result<(), String> {
        self.stream
            .purge()
            .filter(schedule_subject(routine_id))
            .await
            .map(|_| ())
            .map_err(|error| format!("stopping {routine_id}'s schedule: {error}"))
    }
}

/// Whether a fire that scheduled for `scheduled` and arrived at `arrived`
/// is still worth a wake.
///
/// The consumer-side half of the missed-fire rule: NATS fires a recovered
/// past-due schedule immediately, so `arrived - scheduled` is the downtime
/// showing. Over [`STALE_AFTER`] the firing is settled (the mirror still
/// advances `next_at`), never woken on.
pub fn fresh(scheduled: DateTime<Utc>, arrived: DateTime<Utc>) -> bool {
    arrived - scheduled <= STALE_AFTER
}

/// The deferred consumer loop's handle: the trigger shared with the tools.
pub type Shared = Arc<dyn CronTrigger>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_are_per_routine_and_stable_across_names() {
        assert_eq!(
            schedule_subject("routine:01JABC"),
            "schedules.routine.routine:01JABC"
        );
        assert_eq!(
            wake_subject("routine:01JABC"),
            "wakes.routine.routine:01JABC"
        );
    }

    #[test]
    fn a_five_field_expression_becomes_six_field() {
        assert_eq!(nats_schedule("0 9 * * 1-5"), "0 0 9 * * 1-5");
    }

    #[test]
    fn a_fire_within_the_minute_is_fresh_and_one_older_is_not() {
        let scheduled: DateTime<Utc> = "2026-12-11T09:00:00Z".parse().unwrap();
        assert!(fresh(scheduled, scheduled + TimeDelta::seconds(30)));
        assert!(!fresh(scheduled, scheduled + TimeDelta::minutes(5)));
    }
}
