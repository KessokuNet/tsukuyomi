//! The timetable against the live server: a timer armed, come due, fired into a wake, taken and
//! settled, and a routine that repeats.
//!
//! No test here waits on real time: each arms its instants relative to an explicit `now`
//! and asks what is due at that `now`, so the suite runs as fast as the store answers.
//! The store stays live: `Schedule` speaks HTTP to a server (`SurrealRunStore` is a
//! reqwest client), so the embedded in-memory engine the artifacts suite uses is not a
//! drop-in for it — the contract under test is this store's, against a server.
//! Prints `schedule: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use chrono::{TimeDelta, Utc};
use tsukuyomi::schema;
use tsukuyomi_store::schedule::{Outcome, RoutineSchedule};
use tsukuyomi_store::{SurrealConfig, SurrealRunStore, Schedule, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "schedule_timer";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file = tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = DATABASE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// The live timetable, its scratch database made and on the schema.
///
/// Each test takes its own database: they run in parallel, and one `REMOVE DATABASE` under
/// another test's feet is a write conflict, not a test.
async fn live(database: &str) -> Option<Schedule> {
    let Some(mut config) = address() else {
        println!("schedule: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("schedule: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Schedule::new(SurrealRunStore::new(config)))
}

#[tokio::test]
async fn a_timer_comes_due_makes_a_wake_and_is_settled() {
    let Some(schedule) = live(DATABASE).await else {
        return;
    };
    let place = "discord:#test";
    let due = Utc::now() - TimeDelta::seconds(1);
    let timer = schedule
        .arm(place, due, "say hi", Some("request-1"))
        .await
        .expect("a timer");
    assert!(timer.is_fresh(), "a fresh id arms a timer");
    assert!(timer.id.starts_with("timer:"), "{}", timer.id);
    let timer = timer.id;
    // Arming the same request twice is one timer.
    let again = schedule
        .arm(place, Utc::now(), "say hi", Some("request-1"))
        .await
        .expect("the same timer");
    assert_eq!(again.id, timer, "the id names the timer that exists");
    assert!(!again.is_fresh(), "and this call did not arm it");

    let armed = schedule.armed(place).await.expect("what is armed");
    assert_eq!(armed.len(), 1, "{armed:?}");
    assert_eq!(armed[0].note.as_deref(), Some("say hi"));
    // Another place's armed timers are its own.
    assert!(schedule.armed("discord:#other").await.expect("a read").is_empty());

    let due_now = schedule.due_timers(Utc::now(), 10).await.expect("what is due");
    assert!(due_now.iter().any(|due| due.id == timer), "{due_now:?}");

    let wake = schedule
        .fire(&timer, place, "say hi")
        .await
        .expect("a wake");
    assert!(wake.starts_with("wake:"), "{wake}");
    assert!(
        !schedule
            .due_timers(Utc::now(), 10)
            .await
            .expect("a read")
            .iter()
            .any(|due| due.id == timer),
        "a fired timer is not due again"
    );

    let pending = schedule.pending(10).await.expect("the queue");
    let made = pending
        .iter()
        .find(|pending| pending.id == wake)
        .expect("the wake it made");
    assert_eq!(made.place, place);
    assert_eq!(made.text, "say hi");
    assert_eq!(made.reason, "timer");

    schedule.running(&wake).await.expect("taken");
    assert!(
        !schedule
            .pending(10)
            .await
            .expect("a read")
            .iter()
            .any(|pending| pending.id == wake),
        "a wake being run is not handed out again"
    );
    schedule
        .finished(&wake, Outcome::Answered)
        .await
        .expect("settled");

    // The id is the reservation for ever. A retried call after the timer fired finds that
    // timer and arms nothing: a second reminder is exactly what the id exists to prevent.
    let second = schedule
        .arm(place, Utc::now() + TimeDelta::minutes(5), "again", Some("request-2"))
        .await
        .expect("a second timer");
    let fired = second.id.clone();
    schedule
        .fire(&fired, place, "again")
        .await
        .expect("fired twice");
    let retried = schedule
        .arm(place, Utc::now() + TimeDelta::minutes(5), "again", Some("request-2"))
        .await
        .expect("the id still names it");
    assert_eq!(retried.id, fired, "the fired timer is what the id names");
    assert_eq!(retried.state, "fired");
    assert!(
        !schedule
            .due_timers(Utc::now() + TimeDelta::minutes(10), 10)
            .await
            .expect("a read")
            .iter()
            .any(|due| due.id == fired),
        "and it did not arm a second one"
    );

    // A third timer, cancelled before it comes due.
    let other = schedule
        .arm(place, Utc::now() + TimeDelta::hours(1), "later", Some("request-3"))
        .await
        .expect("a timer");
    let other = other.id;
    assert!(schedule.cancel(&other).await.expect("cancelled"));
    assert!(!schedule.cancel(&other).await.expect("cancelled twice"));
    // A cancelled timer keeps its id too: a retry finds the cancelled one, not a new one.
    let again = schedule
        .arm(place, Utc::now() + TimeDelta::hours(2), "later", Some("request-3"))
        .await
        .expect("the id still names it");
    assert_eq!(again.id, other);
    assert_eq!(again.state, "cancelled");
    assert!(schedule.armed(place).await.expect("a read").is_empty());

    // A timer with no note still wakes with something a person can read.
    let blank = schedule
        .arm(place, Utc::now() - TimeDelta::seconds(1), "   ", None)
        .await
        .expect("a timer")
        .id;
    let due = schedule.due_timers(Utc::now(), 10).await.expect("due");
    let blank = due
        .iter()
        .find(|pending| pending.id == blank)
        .expect("it came due");
    assert_eq!(blank.text, "the timer came due");
    schedule
        .fire(&blank.id, place, &blank.text)
        .await
        .expect("fired");
}

#[tokio::test]
async fn a_routine_repeats_and_keeps_its_firings() {
    let Some(schedule) = live("schedule_routine").await else {
        return;
    };
    let place = "discord:#test";
    let id = schedule
        .set_routine(&RoutineSchedule {
            name: "standup".to_string(),
            place: Some(place.to_string()),
            every_ms: Some(60_000),
            note: Some("standup time".to_string()),
            next_at: Some(Utc::now() - TimeDelta::seconds(1)),
            ..Default::default()
        })
        .await
        .expect("a routine");
    assert!(id.starts_with("routine:"), "{id}");

    let due = schedule.due_routines(Utc::now(), 10).await.expect("what is due");
    assert_eq!(due.len(), 1, "{due:?}");
    assert_eq!(due[0].name, "standup");
    assert_eq!(due[0].place.as_deref(), Some(place));

    // One firing: the wake, the run row and the next time are written together.
    let next = Utc::now() + TimeDelta::minutes(1);
    let wake = schedule
        .fire_routine(&id, place, "standup time", Some(next))
        .await
        .expect("a firing");
    assert!(wake.starts_with("wake:"), "{wake}");
    // While that wake has not run, the routine is busy and does not fire again.
    assert!(
        schedule.routine_busy(&id).await.expect("a read"),
        "a pending wake means the routine has not finished"
    );
    schedule
        .finished(&wake, Outcome::Answered)
        .await
        .expect("settled");
    assert!(
        !schedule.routine_busy(&id).await.expect("a read"),
        "a settled wake leaves the routine free"
    );
    assert!(
        schedule
            .due_routines(Utc::now(), 10)
            .await
            .expect("a read")
            .is_empty(),
        "a routine whose next firing is ahead is not due"
    );

    let routines = schedule.routines().await.expect("the routines");
    assert_eq!(routines.len(), 1, "{routines:?}");
    assert_eq!(routines[0].every_ms, Some(60_000));
    assert!(routines[0].next_at.expect("a next time") > Utc::now());

    assert!(schedule.remove_routine("standup").await.expect("removed"));
    assert!(!schedule.remove_routine("standup").await.expect("removed twice"));
    assert!(schedule.routines().await.expect("a read").is_empty());
}

#[tokio::test]
async fn wakes_a_dead_process_was_running_are_requeued() {
    let Some(schedule) = live("schedule_requeue").await else {
        return;
    };
    let wake = schedule
        .wake("discord:#test", "after the crash", "timer", None)
        .await
        .expect("a wake");
    schedule.running(&wake).await.expect("taken");
    assert_eq!(schedule.requeue().await.expect("requeued"), 1);
    assert!(
        schedule
            .pending(10)
            .await
            .expect("a read")
            .iter()
            .any(|pending| pending.id == wake),
        "the wake is back in the queue"
    );
}

#[tokio::test]
async fn a_command_routine_keeps_its_command_and_settles_its_runs() {
    let Some(schedule) = live("schedule_command").await else {
        return;
    };
    let place = "discord:#test";
    let id = schedule
        .set_routine(&RoutineSchedule {
            name: "announce".to_string(),
            place: Some(place.to_string()),
            every_ms: Some(60_000),
            command: Some("printf hello".to_string()),
            timeout_ms: 45_000,
            next_at: Some(Utc::now() - TimeDelta::seconds(1)),
            ..Default::default()
        })
        .await
        .expect("a routine");

    let due = schedule.due_routines(Utc::now(), 10).await.expect("what is due");
    assert_eq!(due.len(), 1, "{due:?}");
    assert_eq!(due[0].command.as_deref(), Some("printf hello"));
    assert_eq!(due[0].timeout_ms, 45_000);

    // The running row is made with the next time, so the routine is busy
    // while its command runs.
    let next = Utc::now() + TimeDelta::minutes(1);
    let run = schedule
        .command_started(&id, Some(next))
        .await
        .expect("a run");
    assert!(run.starts_with("routine_run:"), "{run}");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    assert!(
        schedule.routine_busy(&id).await.expect("a read"),
        "a running command run means the routine is busy"
    );

    // A success settles the row, clears failing, and links its wake.
    schedule
        .command_finished(&run, &id, "exit", Some(0), "hello", Some((place, "routine announce ran: exit code 0")), false)
        .await
        .expect("settled");
    let pending = schedule.pending(10).await.expect("the queue");
    let made = pending
        .iter()
        .find(|wake| wake.text.contains("routine announce ran"))
        .expect("the wake the run linked");
    assert!(
        schedule.routine_busy(&id).await.expect("a read"),
        "its wake is pending, so the routine is busy until it is taken"
    );
    schedule.finished(&made.id, Outcome::Answered).await.expect("settled");
    assert!(
        !schedule.routine_busy(&id).await.expect("a read"),
        "and free once the wake settles"
    );
    assert!(!schedule.routines().await.expect("the routines")[0].failing);

    // A failure with no wake settles failed and sets failing; a run a dead
    // process left running settles as stopped at startup.
    let run = schedule.command_started(&id, Some(next)).await.expect("a run");
    schedule
        .command_finished(&run, &id, "timeout", None, "", None, true)
        .await
        .expect("settled");
    assert!(schedule.routines().await.expect("the routines")[0].failing);
    let _run = schedule.command_started(&id, Some(next)).await.expect("a run");
    assert_eq!(schedule.settle_running_runs().await.expect("settled"), 1);
}
