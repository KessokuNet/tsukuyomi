//! The `nats` scheduler backend against the live bus and store: a real
//! JetStream MessageScheduler holder fires, the clock's consumer turns it
//! into a wake and mirrors `Nats-Schedule-Next` into the routine row; a
//! fire that arrives stale is settled with no wake; a fire with no readable
//! next header settles too and leaves the mirror standing.
//!
//! The three tests share one durable consumer on the one stream — the
//! deployment contract is one bot (one consumer) per bus, so they run one
//! at a time behind [`SERIAL`]; run in parallel, one test's consumer would
//! fetch and drop another test's fire as a routine it cannot find.
//!
//! Needs the compose stack (`docker compose up -d`: SurrealDB on 8000, NATS
//! 2.15 on 4222). Prints `scheduler: SKIPPED` without `SURREALDB_AUTH`;
//! a skip is not a pass. The holder is a per-minute cron, so the fresh-fire
//! case waits for the next minute boundary (bounded, loudly).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use tokio::sync::oneshot;
use tsukuyomi::channels::{Arrival, ContextId, Inbox, Reply, Watch};
use tsukuyomi::clock::{Backend, Poster, Scheduler};
use tsukuyomi::scheduler::{CronTrigger, NatsTrigger, wake_subject};
use tsukuyomi::schema;
use tsukuyomi_store::schedule::RoutineSchedule;
use tsukuyomi_store::{Schedule, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const PLACE: &str = "discord:#sched";
/// How long the fresh-fire case waits for the next minute boundary.
const BOUND: Duration = Duration::from_secs(75);

/// One consumer at a time; see the module doc.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());


fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let mut config = tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .store()
        .expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

fn bus() -> String {
    tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .bus_url()
}

async fn live(database: &str) -> Option<Schedule> {
    let Some(mut config) = address() else {
        println!("scheduler: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("scheduler: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Schedule::new(SurrealRunStore::new(config)))
}

/// An inbox that records what it was asked, answers nobody.
#[derive(Default)]
struct Hears {
    asked: Mutex<Vec<(ContextId, String)>>,
}

#[async_trait]
impl Inbox for Hears {
    async fn ask(
        &self,
        context: ContextId,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        self.asked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((context, arrival.text));
        let (_tx, rx) = oneshot::channel();
        Ok(rx)
    }

    async fn watch(
        &self,
        _context: ContextId,
        _arrival: Arrival,
    ) -> Result<Watch, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "scheduler test".to_string(),
        })
    }

    async fn follow(
        &self,
        _context: ContextId,
        _message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "scheduler test".to_string(),
        })
    }
}

/// A cron routine due at `next`, named `name`.
async fn cron_routine(schedule: &Schedule, name: &str, next: chrono::DateTime<Utc>) -> String {
    schedule
        .set_routine(&RoutineSchedule {
            name: name.to_string(),
            place: Some(PLACE.to_string()),
            every_ms: None,
            cron: Some("* * * * *".to_string()),
            tz: Some("UTC".to_string()),
            note: Some(format!("{name} wake")),
            next_at: Some(next),
        })
        .await
        .expect("a routine")
}

fn clock(schedule: Schedule, trigger: Arc<NatsTrigger>) -> Arc<Scheduler> {
    Arc::new(Scheduler::new(
        schedule,
        Arc::new(Hears::default()),
        Arc::new(Poster::new(&[])),
        Backend::Nats,
        Some(trigger),
    ))
}

/// Publish one fire-shaped message for `routine_id` straight onto its wake
/// subject, with the given next header (or none): the consumer under test
/// cannot tell it from a server fire.
async fn fire(
    trigger: &NatsTrigger,
    routine_id: &str,
    next_header: Option<String>,
) {
    let (tx_subject, headers): (String, nats::HeaderMap) = {
        let mut headers = nats::HeaderMap::new();
        headers.insert("X-Routine-Id", nats::HeaderValue::from(routine_id));
        if let Some(next) = &next_header {
            headers.insert("Nats-Schedule-Next", nats::HeaderValue::from(next.as_str()));
        }
        (wake_subject(routine_id), headers)
    };
    trigger
        .publish_fire(tx_subject, headers)
        .await
        .expect("a fire published");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_real_holder_fire_wakes_and_mirrors_next() {
    let _serial = SERIAL.lock().await;
    let Some(schedule) = live("sched_real").await else {
        return;
    };
    let trigger = Arc::new(
        NatsTrigger::connect(&bus())
            .await
            .expect("the bus, with JetStream schedules"),
    );
    // Due just before the next minute boundary: the holder's next fire is
    // that boundary, and the row's mirror already says so.
    let now = Utc::now();
    let boundary = now + TimeDelta::seconds(62 - now.timestamp() % 60);
    let id = cron_routine(&schedule, "real", boundary).await;
    let row = schedule.routine_by_id(&id).await.unwrap().expect("the routine");
    trigger.arm(&row).await.expect("the holder published");

    let clock = clock(schedule.clone(), trigger.clone());
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let clock = clock.clone();
        async move { clock.run_fires(stop).await }
    });
    let deadline = tokio::time::Instant::now() + BOUND;
    loop {
        let firings = schedule.firings(&id).await.unwrap_or(0);
        if firings >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the holder did not fire within {BOUND:?}: firings={firings}"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let _ = stop_tx.send(true);
    let _ = consumer.await;
    let after = schedule.routine_by_id(&id).await.unwrap().expect("the routine");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1, "one wake row");
    let mirrored = after.next_at.expect("a mirrored next time");
    assert!(
        mirrored > boundary,
        "next_at mirrored past the fire it came from: {mirrored} <= {boundary}"
    );
    trigger.disarm(&id).await.expect("the holder purged");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_fire_settles_without_waking() {
    let _serial = SERIAL.lock().await;
    let Some(schedule) = live("sched_stale").await else {
        return;
    };
    let trigger = Arc::new(
        NatsTrigger::connect(&bus())
            .await
            .expect("the bus, with JetStream schedules"),
    );
    let past = Utc::now() - TimeDelta::minutes(5);
    let id = cron_routine(&schedule, "stale", past).await;
    let clock = clock(schedule.clone(), trigger.clone());
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let clock = clock.clone();
        async move { clock.run_fires(stop).await }
    });
    // A fire read five minutes late: settled, no wake. (No hand-set
    // `Nats-Schedule-Next`: the server reads that header without
    // `Nats-Scheduler` as a cancel and refuses it with 10212 — the header
    // mirror itself is proven by the real-fire test above.)
    fire(&trigger, &id, None).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let _ = stop_tx.send(true);
    let _ = consumer.await;
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        0,
        "five minutes late is settled, not woken on"
    );
    let after = schedule.routine_by_id(&id).await.unwrap().expect("the routine");
    assert_eq!(
        after.next_at.map(|at| at.timestamp_millis()),
        Some(past.timestamp_millis()),
        "the mirror is unchanged by a headerless settled fire, never cleared"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fire_without_a_next_header_keeps_its_mirror() {
    let _serial = SERIAL.lock().await;
    let Some(schedule) = live("sched_nohdr").await else {
        return;
    };
    let trigger = Arc::new(
        NatsTrigger::connect(&bus())
            .await
            .expect("the bus, with JetStream schedules"),
    );
    let due = Utc::now() - TimeDelta::seconds(5);
    let id = cron_routine(&schedule, "nohdr", due).await;
    let clock = clock(schedule.clone(), trigger.clone());
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let clock = clock.clone();
        async move { clock.run_fires(stop).await }
    });
    fire(&trigger, &id, None).await;
    // Bounded poll: the wake row is the proof the consumer read the fire.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if schedule.firings(&id).await.unwrap_or(0) >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the headerless fire never became a wake"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = stop_tx.send(true);
    let _ = consumer.await;
    let after = schedule.routine_by_id(&id).await.unwrap().expect("the routine");
    // SurrealDB keeps milliseconds; compare at that precision.
    assert_eq!(
        after.next_at.map(|at| at.timestamp_millis()),
        Some(due.timestamp_millis()),
        "a missing header must not clear the mirror to NONE"
    );
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        1,
        "a fresh fire with no header still wakes, on the mirror it kept"
    );
}