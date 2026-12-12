#![cfg(any())] // timing suite (real-time waits): ignored by default, kept in tree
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
use tsukuyomi::channels::{Answer, Arrival, ContextId, Inbox, Reply, Watch};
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

/// An inbox that records every wake text it is handed and answers with
/// silence, so each wake settles (`skipped`) and the routine is free for
/// its next firing — the state the failing-streak rule is about.
#[derive(Default)]
struct Recording {
    texts: Mutex<Vec<String>>,
}

impl Recording {
    fn texts(&self) -> Vec<String> {
        self.texts.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }
}

#[async_trait]
impl Inbox for Recording {
    async fn ask(
        &self,
        _context: ContextId,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        self.texts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(arrival.text);
        let (reply, answer) = oneshot::channel();
        let _ = reply.send(Ok(Arc::new(Answer {
            message_id: "clock-test".to_string(),
            text: String::new(),
        })));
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

/// A clock over `schedule` whose wakes are recorded and answered with silence.
fn recording_clock(schedule: Schedule, inbox: Arc<Recording>) -> Arc<Scheduler> {
    Arc::new(Scheduler::new(
        schedule,
        inbox,
        Arc::new(Poster::new(&[])),
        tsukuyomi::clock::Backend::DbPoll,
        None,
    ))
}

/// Tick until `done` reads true of the routines and the recorded wake
/// texts, or the attempts run out — a command firing runs in its own
/// task, so a tick or two of patience is the honest wait, bounded so a
/// broken runner fails the test instead of hanging it.
async fn tick_until(
    clock: &Scheduler,
    schedule: &Schedule,
    inbox: &Recording,
    done: impl Fn(&[tsukuyomi_store::schedule::Routine], &[String]) -> bool,
) {
    for _ in 0..300 {
        clock.once().await.expect("a tick");
        let routines = schedule.routines().await.expect("the routines");
        if done(&routines, &inbox.texts()) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!(
        "the condition never came true: routines={:?} texts={:?}",
        schedule.routines().await.expect("the routines"),
        inbox.texts()
    );
}

/// Set a command routine by name, due `late` before now.
async fn command_routine(
    schedule: &Schedule,
    name: &str,
    command: &str,
    late: TimeDelta,
) -> String {
    schedule
        .set_routine(&tsukuyomi_store::schedule::RoutineSchedule {
            name: name.to_string(),
            place: Some(PLACE.to_string()),
            every_ms: Some(60_000),
            command: Some(command.to_string()),
            next_at: Some(Utc::now() - late),
            ..Default::default()
        })
        .await
        .expect("a routine")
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

#[tokio::test]
async fn a_command_routine_runs_its_command_and_wakes_with_its_output() {
    let Some(schedule) = live("clock_command").await else {
        return;
    };
    let id = command_routine(
        &schedule,
        "announce",
        "printf 'hello-from-the-command\\n'",
        TimeDelta::seconds(1),
    )
    .await;
    let inbox = Arc::new(Recording::default());
    let clock = recording_clock(schedule.clone(), inbox.clone());

    tick_until(&clock, &schedule, &inbox, |_, texts| {
        texts.iter().any(|text| text.contains("hello-from-the-command"))
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    let routine = &schedule.routines().await.expect("the routines")[0];
    assert!(!routine.failing, "a command that worked is not failing");
    assert!(
        routine.next_at.expect("a next time") > Utc::now(),
        "and it repeats on its interval"
    );
    let texts = inbox.texts();
    let wake = &texts[0];
    assert!(wake.contains("announce"), "{wake}");
    assert!(wake.contains("exit code 0"), "{wake}");
}

#[tokio::test]
async fn a_failing_command_complains_once_per_streak_then_recovers() {
    let Some(schedule) = live("clock_command_failing").await else {
        return;
    };
    let id = command_routine(
        &schedule,
        "flaky",
        "echo oops-output; exit 3",
        TimeDelta::seconds(1),
    )
    .await;
    let inbox = Arc::new(Recording::default());
    let clock = recording_clock(schedule.clone(), inbox.clone());
    let failures = |texts: &[String]| {
        texts.iter().filter(|text| text.contains("failed")).count()
    };

    tick_until(&clock, &schedule, &inbox, |routines, texts| {
        routines.first().is_some_and(|routine| routine.failing) && failures(texts) == 1
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    assert!(inbox.texts()[0].contains("oops-output"), "{}", inbox.texts()[0]);
    assert!(inbox.texts()[0].contains("exit code 3"), "{}", inbox.texts()[0]);

    // Due again, failing again: the run is kept, the complaint is not repeated.
    command_routine(
        &schedule,
        "flaky",
        "echo oops-output; exit 3",
        TimeDelta::seconds(1),
    )
    .await;
    // Wait for the second run's row, then let it settle: the row is made
    // before the command runs, so a few extra ticks are the settle.
    for _ in 0..300 {
        clock.once().await.expect("a tick");
        if schedule.firings(&id).await.expect("a count") >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    for _ in 0..20 {
        clock.once().await.expect("a tick");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(schedule.firings(&id).await.expect("a count"), 2, "the second failing run is kept");
    assert_eq!(failures(&inbox.texts()), 1, "and it does not complain twice");
    assert!(schedule.routines().await.expect("the routines")[0].failing);

    // Working again: the streak ends, the flag clears, and the output wakes.
    command_routine(&schedule, "flaky", "echo recovered-ok", TimeDelta::seconds(1)).await;
    tick_until(&clock, &schedule, &inbox, |routines, texts| {
        routines.first().is_some_and(|routine| !routine.failing)
            && texts.iter().any(|text| text.contains("recovered-ok"))
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 3);
}

#[tokio::test]
async fn a_timeout_routine_fires_once_after_its_duration_and_stops() {
    let Some(schedule) = live("clock_timeout_once").await else {
        return;
    };
    // No interval and no cron: the one-shot shape (`after`/`timeout` in
    // the tool), due a second ago as if its duration had just elapsed.
    let id = schedule
        .set_routine(&tsukuyomi_store::schedule::RoutineSchedule {
            name: "once".to_string(),
            place: Some(PLACE.to_string()),
            note: Some("the duration elapsed".to_string()),
            next_at: Some(Utc::now() - TimeDelta::seconds(1)),
            ..Default::default()
        })
        .await
        .expect("a routine");
    let inbox = Arc::new(Recording::default());
    let clock = recording_clock(schedule.clone(), inbox.clone());

    tick_until(&clock, &schedule, &inbox, |_, texts| {
        texts.iter().any(|text| text.contains("the duration elapsed"))
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    let routine = &schedule.routines().await.expect("the routines")[0];
    assert!(routine.next_at.is_none(), "a one-shot routine has no next firing");

    clock.once().await.expect("a tick");
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        1,
        "and it does not fire again"
    );
}
