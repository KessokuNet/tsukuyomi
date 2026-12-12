//! The clock's three rules, against the live store: a routine that has not finished does not
//! fire again, a firing that came due while the process was down is settled rather than
//! replayed, and a routine that cannot fire fails once rather than every tick.
//!
//! Due-time decisions read the clock's `with_now` fake, so a test sets the
//! fake instant past due, ticks, and asserts — no test sleeps or polls on
//! wall time. (A command firing's run and a wake's dispatch are spawned
//! tasks, so the command tests step real ticks until the store and the
//! inbox show the run settled; each tick's store awaits are what let those
//! tasks run. The step bound is a failure guard, not a wait.)
//!
//! The inbox here never answers, so a fired wake stays `running` — which is exactly the state
//! the busy rule is about. Prints `clock: SKIPPED` without `SURREALDB_AUTH`; a skip is not a
//! pass.
//!
//! The store stays live: `Schedule` speaks HTTP to a server (`SurrealRunStore`
//! is a reqwest client over a config), so the embedded in-memory engine is
//! not a drop-in for it. The contract under test is the server store's; the
//! fake clock is what makes it fast, not a fake store.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::oneshot;
use tsukuyomi::channels::{Answer, ContextId, Inbox, Message, Reply, Watch};
use tsukuyomi::clock::{Backend, Poster, Scheduler};
use tsukuyomi::schema;
use tsukuyomi_store::{Schedule, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const PLACE: &str = "discord:#clock";
/// The most ticks a stepped wait takes before the condition it waits for is
/// declared never to have come. A tick is real store work, and the spawned
/// command and dispatch tasks it waits on run during its awaits, so a
/// handful of ticks settles a `printf`; the bound only keeps a broken
/// runner a failure instead of a hang.
const MAX_TICKS: usize = 60;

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

/// The instant the clock under test believes it is. A test starts it at the
/// wall clock, then sets due instants relative to it and reads it back for
/// assertions; the scheduler never sees real time again.
type FakeNow = Arc<Mutex<DateTime<Utc>>>;

fn fake_now() -> FakeNow {
    Arc::new(Mutex::new(Utc::now()))
}

fn read_now(fake: &FakeNow) -> DateTime<Utc> {
    *fake.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn now_fn(fake: &FakeNow) -> impl Fn() -> DateTime<Utc> + Send + Sync + 'static {
    let fake = Arc::clone(fake);
    move || *fake.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// An inbox that takes a wake and never answers it, so the wake stays `running`.
///
/// A hand fake, deliberately: the assertion is that the reply sender is
/// held, unanswered, for the whole test. Dropping it would answer the wake
/// with a failure and settle it, which is the opposite of the state under
/// test; a mock expectation would bury that lifetime in a captured vec.
#[derive(Default)]
struct Hears {
    held: Mutex<Vec<oneshot::Sender<Reply>>>,
}

#[async_trait]
impl Inbox for Hears {
    async fn ask(
        &self,
        _context: ContextId,
        _arrival: Message,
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
        _arrival: Message,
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

/// The recording inbox: every wake
/// text is pushed into the test's vec and answered with silence, so each wake
/// settles (`skipped`) and the routine is free for its next firing — the
/// state the failing-streak rule is about. Hand-written: `mock!` for this
/// external async trait fought the macro syntax, and the behavior needed
/// is two closures' worth.
struct RecordingInbox {
    texts: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Inbox for RecordingInbox {
    async fn ask(
        &self,
        _context: ContextId,
        arrival: Message,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        self.texts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(arrival.text());
        let (reply, answer) = oneshot::channel();
        let _ = reply.send(Ok(Arc::new(Answer::new("clock-test", ""))));
        Ok(answer)
    }

    async fn watch(
        &self,
        _context: ContextId,
        _arrival: Message,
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

/// A clock over `schedule` whose wakes are recorded (see
/// [`RecordingInbox`]) and answered with silence, judging due-ness by
/// `fake`.
fn recording_clock(
    schedule: Schedule,
    fake: &FakeNow,
) -> (Arc<Scheduler>, Arc<Mutex<Vec<String>>>) {
    let texts = Arc::new(Mutex::new(Vec::new()));
    let inbox = RecordingInbox { texts: Arc::clone(&texts) };
    let clock = Arc::new(
        Scheduler::new(schedule, Arc::new(inbox), Arc::new(Poster::new(&[])), Backend::DbPoll, None)
            .with_now(now_fn(fake)),
    );
    (clock, texts)
}

/// A clock over `schedule` that answers nobody, judging due-ness by `fake`.
fn clock(schedule: Schedule, fake: &FakeNow) -> Arc<Scheduler> {
    Arc::new(
        Scheduler::new(
            schedule,
            Arc::new(Hears::default()),
            Arc::new(Poster::new(&[])),
            Backend::DbPoll,
            None,
        )
        .with_now(now_fn(fake)),
    )
}

fn texts_of(texts: &Mutex<Vec<String>>) -> Vec<String> {
    texts.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
}

/// Tick until `done` reads true of the routines and the recorded wake texts,
/// or the steps run out. Stepping, not sleeping: a command firing runs in
/// its own spawned task, and each tick's store awaits are what let it and
/// the dispatch task run to the state `done` describes.
async fn tick_until(
    clock: &Scheduler,
    schedule: &Schedule,
    texts: &Mutex<Vec<String>>,
    done: impl Fn(&[tsukuyomi_store::schedule::Routine], &[String]) -> bool,
) {
    for _ in 0..MAX_TICKS {
        clock.once().await.expect("a tick");
        let routines = schedule.routines().await.expect("the routines");
        if done(&routines, &texts_of(texts)) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!(
        "the condition never came true: routines={:?} texts={:?}",
        schedule.routines().await.expect("the routines"),
        texts_of(texts)
    );
}

/// Set a command routine by name, due `late` before the fake now.
async fn command_routine(
    schedule: &Schedule,
    fake: &FakeNow,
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
            next_at: Some(read_now(fake) - late),
            ..Default::default()
        })
        .await
        .expect("a routine")
}

/// Set a routine by name, due `late` before the fake now.
async fn routine(
    schedule: &Schedule,
    fake: &FakeNow,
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
            next_at: Some(read_now(fake) - late),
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
    let fake = fake_now();
    let id = routine(
        &schedule,
        &fake,
        "standup",
        Some(PLACE),
        Some("standup time"),
        TimeDelta::seconds(1),
    )
    .await;
    let clock = clock(schedule.clone(), &fake);

    clock.once().await.expect("a tick");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);

    // Due again, and the last wake is still running: nothing fires, and it moves on.
    routine(
        &schedule,
        &fake,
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
    assert!(moved > read_now(&fake), "and its next time moved on");
}

#[tokio::test]
async fn a_firing_missed_while_down_is_settled_not_replayed() {
    let Some(schedule) = live("clock_late").await else {
        return;
    };
    let fake = fake_now();
    let id = routine(
        &schedule,
        &fake,
        "stale",
        Some(PLACE),
        Some("missed"),
        TimeDelta::minutes(10),
    )
    .await;
    let clock = clock(schedule.clone(), &fake);

    clock.once().await.expect("a tick");
    assert_eq!(
        schedule.firings(&id).await.expect("a count"),
        0,
        "ten minutes late is settled, not made up"
    );
    let moved = schedule.routines().await.expect("a read")[0]
        .next_at
        .expect("a next time");
    assert!(moved > read_now(&fake), "and it is scheduled ahead");
}

#[tokio::test]
async fn a_routine_that_cannot_fire_fails_once_then_recovers() {
    let Some(schedule) = live("clock_failing").await else {
        return;
    };
    let fake = fake_now();
    // No place: nothing can be woken, so every firing would fail.
    let id = routine(
        &schedule,
        &fake,
        "homeless",
        None,
        Some("nobody to tell"),
        TimeDelta::seconds(1),
    )
    .await;
    let clock = clock(schedule.clone(), &fake);

    clock.once().await.expect("a tick");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 0);
    let failing = schedule.routines().await.expect("a read")[0].failing;
    assert!(failing, "a routine that cannot fire is failing");

    // Due again: still nothing, and still failing rather than a second complaint.
    routine(
        &schedule,
        &fake,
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
        &fake,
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
    let fake = fake_now();
    let id = command_routine(
        &schedule,
        &fake,
        "announce",
        "printf 'hello-from-the-command\\n'",
        TimeDelta::seconds(1),
    )
    .await;
    let (clock, texts) = recording_clock(schedule.clone(), &fake);

    tick_until(&clock, &schedule, &texts, |_, texts| {
        texts.iter().any(|text| text.contains("hello-from-the-command"))
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    let routine = &schedule.routines().await.expect("the routines")[0];
    assert!(!routine.failing, "a command that worked is not failing");
    assert!(
        routine.next_at.expect("a next time") > read_now(&fake),
        "and it repeats on its interval"
    );
    let texts = texts_of(&texts);
    let wake = &texts[0];
    assert!(wake.contains("announce"), "{wake}");
    assert!(wake.contains("exit code 0"), "{wake}");
}

#[tokio::test]
async fn a_failing_command_complains_once_per_streak_then_recovers() {
    let Some(schedule) = live("clock_command_failing").await else {
        return;
    };
    let fake = fake_now();
    let id = command_routine(
        &schedule,
        &fake,
        "flaky",
        "echo oops-output; exit 3",
        TimeDelta::seconds(1),
    )
    .await;
    let (clock, texts) = recording_clock(schedule.clone(), &fake);
    let failures = |texts: &[String]| texts.iter().filter(|text| text.contains("failed")).count();

    tick_until(&clock, &schedule, &texts, |routines, texts| {
        routines.first().is_some_and(|routine| routine.failing) && failures(texts) == 1
    })
    .await;
    assert_eq!(schedule.firings(&id).await.expect("a count"), 1);
    assert!(texts_of(&texts)[0].contains("oops-output"), "{}", texts_of(&texts)[0]);
    assert!(texts_of(&texts)[0].contains("exit code 3"), "{}", texts_of(&texts)[0]);

    // Let the first wake settle before the second firing is armed: while it
    // is pending the routine is busy, and a tick that finds it busy settles
    // without firing. The routine's next time is ahead of the fake now, so
    // these ticks fire nothing while the dispatch task settles the wake.
    for _ in 0..MAX_TICKS {
        clock.once().await.expect("a tick");
        if !schedule.routine_busy(&id).await.expect("a read") {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!schedule.routine_busy(&id).await.expect("a read"), "the first wake settled");

    // Due again, failing again: the run is kept, the complaint is not repeated.
    // No wake is made for a streak's later failures, so there is no inbox
    // signal to step to: the run row settling (the routine free again) is
    // the observable end of the second run.
    command_routine(
        &schedule,
        &fake,
        "flaky",
        "echo oops-output; exit 3",
        TimeDelta::seconds(1),
    )
    .await;
    let mut settled = false;
    for _ in 0..MAX_TICKS {
        clock.once().await.expect("a tick");
        if schedule.firings(&id).await.expect("a count") >= 2
            && !schedule.routine_busy(&id).await.expect("a read")
        {
            settled = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(settled, "the second failing run never settled");
    assert_eq!(schedule.firings(&id).await.expect("a count"), 2, "the second failing run is kept");
    assert_eq!(failures(&texts_of(&texts)), 1, "and it does not complain twice");
    assert!(schedule.routines().await.expect("the routines")[0].failing);

    // Working again: the streak ends, the flag clears, and the output wakes.
    command_routine(
        &schedule,
        &fake,
        "flaky",
        "echo recovered-ok",
        TimeDelta::seconds(1),
    )
    .await;
    tick_until(&clock, &schedule, &texts, |routines, texts| {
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
    let fake = fake_now();
    // No interval and no cron: the one-shot shape (`after`/`timeout` in
    // the tool), due a second ago as if its duration had just elapsed.
    let id = schedule
        .set_routine(&tsukuyomi_store::schedule::RoutineSchedule {
            name: "once".to_string(),
            place: Some(PLACE.to_string()),
            note: Some("the duration elapsed".to_string()),
            next_at: Some(read_now(&fake) - TimeDelta::seconds(1)),
            ..Default::default()
        })
        .await
        .expect("a routine");
    let (clock, texts) = recording_clock(schedule.clone(), &fake);

    tick_until(&clock, &schedule, &texts, |_, texts| {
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
