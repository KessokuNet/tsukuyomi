//! The clock's three rules, against the live store: a routine that has not finished does not
//! fire again, a firing that came due while the process was down is settled rather than
//! replayed, and a routine that cannot fire fails once rather than every tick.
//!
//! The inbox here never answers, so a fired wake stays `running` — which is exactly the state
//! the busy rule is about. Prints `clock: SKIPPED` without `SURREALDB_AUTH`; a skip is not a
//! pass.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use tokio::sync::oneshot;
use tsukuyomi::channels::{Arrival, ContextId, Inbox, Reply, Watch};
use tsukuyomi::clock::{Poster, Scheduler};
use tsukuyomi::schema;
use tsukuyomi_store::{Schedule, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const PLACE: &str = "discord:#clock";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file = tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// The live timetable, its scratch database made and on the schema.
async fn live(database: &str) -> Option<Schedule> {
    let Some(mut config) = address() else {
        println!("clock: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("clock: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Schedule::new(SurrealRunStore::new(config)))
}

/// An inbox that takes a wake and never answers it, so the wake stays `running`.
#[derive(Default)]
struct Hears {
    held: Mutex<Vec<oneshot::Sender<Reply>>>,
}

#[async_trait]
impl Inbox for Hears {
    async fn ask(
        &self,
        _context: ContextId,
        _arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        let (reply, answer) = oneshot::channel();
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(reply);
        Ok(answer)
    }

    async fn watch(
        &self,
        _context: ContextId,
        _arrival: Arrival,
    ) -> Result<Watch, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "clock test".to_string(),
        })
    }

    async fn follow(
        &self,
        _context: ContextId,
        _message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "clock test".to_string(),
        })
    }
}

/// A clock over `schedule` that answers nobody.
fn clock(schedule: Schedule) -> Arc<Scheduler> {
    Arc::new(Scheduler::new(
        schedule,
        Arc::new(Hears::default()),
        Arc::new(Poster::new(&[])),
        tsukuyomi::clock::Backend::DbPoll,
        None,
    ))
}

/// Set a routine by name, due `late` before now.
async fn routine(
    schedule: &Schedule,
    name: &str,
    place: Option<&str>,
    note: Option<&str>,
    late: TimeDelta,
) -> String {
    schedule
        .set_routine(&tsukuyomi_store::schedule::RoutineSchedule {
            name: name.to_string(),
            place: place.map(str::to_string),
            every_ms: Some(60_000),
            note: note.map(str::to_string),
            next_at: Some(Utc::now() - late),
            ..Default::default()
        })
        .await
        .expect("a routine")
}

#[tokio::test]
async fn a_routine_whose_last_firing_has_not_finished_does_not_fire_again() {
    let Some(schedule) = live("clock_busy").await else {
        return;
    };
    let id = routine(
        &schedule,
        "standup",
        Some(PLACE),
        Some("standup time"),
        TimeDelta::seconds(1),
    )
    .await;
    let clock = clock(schedule.clone());

    clock.once().await.expect("a tick");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);

    // Due again, and the last wake is still running: nothing fires, and it moves on.
    routine(
        &schedule,
        "standup",
        Some(PLACE),
        Some("standup time"),
        TimeDelta::seconds(1),
    )
    .await;
    clock.once().await.expect("a tick");
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        1,
        "a routine that has not finished does not stack another turn"
    );
    let moved = schedule.routines().await.expect("a read")[0]
        .next_at
        .expect("a next time");
    assert!(moved > Utc::now(), "and its next time moved on");
}

#[tokio::test]
async fn a_firing_missed_while_down_is_settled_not_replayed() {
    let Some(schedule) = live("clock_late").await else {
        return;
    };
    let id = routine(
        &schedule,
        "stale",
        Some(PLACE),
        Some("missed"),
        TimeDelta::minutes(10),
    )
    .await;
    let clock = clock(schedule.clone());

    clock.once().await.expect("a tick");
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        0,
        "ten minutes late is settled, not made up"
    );
    let moved = schedule.routines().await.expect("a read")[0]
        .next_at
        .expect("a next time");
    assert!(moved > Utc::now(), "and it is scheduled ahead");
}

#[tokio::test]
async fn a_routine_that_cannot_fire_fails_once_then_recovers() {
    let Some(schedule) = live("clock_failing").await else {
        return;
    };
    // No place: nothing can be woken, so every firing would fail.
    let id = routine(
        &schedule,
        "homeless",
        None,
        Some("nobody to tell"),
        TimeDelta::seconds(1),
    )
    .await;
    let clock = clock(schedule.clone());

    clock.once().await.expect("a tick");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 0);
    let failing = schedule.routines().await.expect("a read")[0].failing;
    assert!(failing, "a routine that cannot fire is failing");

    // Due again: still nothing, and still failing rather than a second complaint.
    routine(
        &schedule,
        "homeless",
        None,
        Some("nobody to tell"),
        TimeDelta::seconds(1),
    )
    .await;
    clock.once().await.expect("a tick");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 0);
    assert!(schedule.routines().await.expect("a read")[0].failing);

    // Given somewhere to wake, it fires and stops failing.
    routine(
        &schedule,
        "homeless",
        Some(PLACE),
        Some("nobody to tell"),
        TimeDelta::seconds(1),
    )
    .await;
    clock.once().await.expect("a tick");
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        1,
        "a firing that works is a success"
    );
    assert!(
        !schedule.routines().await.expect("a read")[0].failing,
        "and it clears the flag"
    );
}
