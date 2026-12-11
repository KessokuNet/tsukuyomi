//! The clock: timers and routines come due, and the wakes they make are run.
//!
//! Nothing here keeps state in the process. A tick asks the database what is due, writes the
//! wake rows that firing makes, and hands every pending wake to its conversation's turn; a
//! process that dies between two ticks loses nothing, because the rows say what was pending.
//! The only in-memory decision is "do not hand the same wake out twice in one tick", and the
//! `running` state is what makes that true across ticks and across restarts.
//!
//! A wake is delivered as an arrival the bot treats as addressed: a timer is something the
//! bot itself armed, or a person asked for. Whether the turn answers is the turn's decision.
//! Its answer is what settles the row — `done` when it said something, `skipped` when it chose
//! silence — which is the same distinction the gate makes, kept where the wake is.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::{MissedTickBehavior, interval};
use tsukuyomi_core::Error;
use tsukuyomi_store::schedule::{Outcome, Pending, Routine, Schedule};

use crate::channels::{Arrival, ContextId, Inbox};
use crate::platforms::{Platform, Stop, stopped};

/// How often the clock looks. A timer is late by at most this, which is under what anyone
/// asking for a reminder can tell, and one query per second is nothing beside a turn.
const TICK: Duration = Duration::from_secs(1);
/// How many due rows one tick takes. A backlog is worked off a batch at a time rather than in
/// one unbounded read.
const BATCH: usize = 32;
/// The least a routine may repeat by: a zero or negative interval would spin.
const SHORTEST: i64 = 1_000;
/// How late a firing may be and still be made up.
///
/// A process that was down for an hour has not missed an hour of work it should now do in a
/// burst: the firings that came due while nobody was listening are settled, not replayed, as
/// pots settles them. A tick that is a second or two late still fires.
const LATE: TimeDelta = TimeDelta::seconds(60);

/// Where a wake's answer is said, when the turn ended.
///
/// A turn's answer reaches Discord because the Discord wire answers the request it sent. A
/// wake has no such request: the clock asked, not a person. So the answer is posted to the
/// place by the platform that owns it — the part of `discord:#123` before the colon — which is
/// what makes a reminder a reminder rather than a sentence written to nobody.
pub struct Poster {
    platforms: BTreeMap<String, Arc<dyn Platform>>,
}

impl Poster {
    /// The platforms a wake may speak on.
    pub fn new(platforms: &[Arc<dyn Platform>]) -> Self {
        Self {
            platforms: platforms
                .iter()
                .map(|platform| (platform.name().to_string(), Arc::clone(platform)))
                .collect(),
        }
    }

    /// `place` as the platform and the address it answers to.
    fn route<'a>(&self, place: &'a str) -> Result<(&'a str, &'a str), String> {
        let (name, to) = place
            .split_once(':')
            .ok_or_else(|| format!("`{place}` is not a place address"))?;
        if !self.platforms.contains_key(name) {
            return Err(format!("no platform named `{name}` is plugged in"));
        }
        Ok((name, to))
    }

    /// Say `text` at `place`. A platform that cannot speak there says why, and the wake's
    /// answer is lost rather than the runtime being taken down for it.
    pub async fn post(&self, place: &str, text: &str) -> Result<String, String> {
        let (name, to) = self.route(place)?;
        let platform = &self.platforms[name];
        platform
            .send(to, text)
            .await
            .map_err(|error| format!("`{name}` could not say it at `{to}`: {error}"))
    }
}

/// The timetable, the inbox its wakes run through, and the places their answers go.
pub struct Scheduler {
    schedule: Schedule,
    inbox: Arc<dyn Inbox>,
    poster: Arc<Poster>,
}

impl Scheduler {
    /// A clock over `schedule`, delivering wakes to `inbox` and posting answers through
    /// `poster`.
    pub fn new(schedule: Schedule, inbox: Arc<dyn Inbox>, poster: Arc<Poster>) -> Self {
        Self {
            schedule,
            inbox,
            poster,
        }
    }

    /// Run until `stop` turns true.
    ///
    /// A failure is logged and the next tick tries again: a database that is briefly away must
    /// not stop the clock, and a tick that keeps failing says so every second rather than
    /// silently.
    pub async fn run(self, mut stop: Stop) {
        // Wakes a previous process was running when it died go back in the queue. One process
        // owns a bot, so nothing else can be running them.
        match self.schedule.requeue().await {
            Ok(0) => {}
            Ok(requeued) => tracing::info!(requeued, "wakes a stopped process left were requeued"),
            Err(error) => tracing::warn!(%error, "the wake queue could not be replayed"),
        }
        let mut ticker = interval(TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(error) = self.tick().await {
                        tracing::warn!(%error, "the clock could not read the timetable");
                    }
                }
                _ = stopped(&mut stop) => break,
            }
        }
    }

    /// One look, for a caller that wants to see what it does.
    pub async fn once(&self) -> Result<(), Error> {
        self.tick().await
    }

    /// One look: what is due, then what is waiting.
    async fn tick(&self) -> Result<(), Error> {
        let now = Utc::now();
        for timer in self.schedule.due_timers(now, BATCH).await? {
            if let Err(error) = self
                .schedule
                .fire(&timer.id, &timer.place, &timer.text)
                .await
            {
                tracing::warn!(%error, timer = %timer.id, "a timer came due and did not fire");
            }
        }
        for routine in self.schedule.due_routines(now, BATCH).await? {
            self.fire_routine(&routine, now).await;
        }
        for wake in self.schedule.pending(BATCH).await? {
            self.dispatch(wake).await;
        }
        Ok(())
    }

    /// One routine firing: its wake, its run row, and its next time.
    async fn fire_routine(&self, routine: &Routine, now: DateTime<Utc>) {
        let next = match (&routine.cron, routine.every_ms) {
            (Some(cron), _) => {
                tracing::warn!(
                    routine = %routine.name,
                    %cron,
                    "cron routines are not built: this one fires no more"
                );
                None
            }
            (None, Some(every)) => next_after(routine.next_at.unwrap_or(now), every, now),
            (None, None) => None,
        };
        // A firing that came due while nobody was listening is settled, not made up.
        let due = routine.next_at.unwrap_or(now);
        if !should_fire(due, now) {
            tracing::info!(
                routine = %routine.name,
                late_seconds = (now - due).num_seconds(),
                "a routine's missed firing was settled rather than replayed"
            );
            self.advance(routine, next).await;
            return;
        }
        match self.schedule.routine_busy(&routine.id).await {
            Ok(true) => {
                tracing::info!(
                    routine = %routine.name,
                    "a routine's last firing has not finished; this one waits"
                );
                self.advance(routine, next).await;
                return;
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%error, routine = %routine.name, "a routine's last firing could not be read");
            }
        }
        match (&routine.place, &routine.note) {
            (Some(place), Some(note)) => {
                match self
                    .schedule
                    .fire_routine(&routine.id, place, note, next)
                    .await
                {
                    Ok(_) => {}
                    Err(error) => {
                        // One complaint per failure streak: the flag is what makes the second
                        // failure of the same run quiet, and a successful firing clears it.
                        if routine.failing {
                            tracing::debug!(%error, routine = %routine.name, "a routine failed again");
                        } else {
                            tracing::warn!(%error, routine = %routine.name, "a routine came due and made no wake");
                        }
                        if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                            tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                        }
                        self.advance(routine, next).await;
                    }
                }
            }
            _ => {
                if !routine.failing {
                    tracing::warn!(
                        routine = %routine.name,
                        "a routine needs a place and a note to wake anyone; this one has not both"
                    );
                }
                // A routine that cannot fire is failing, not idle: the flag is what makes the
                // next attempt quiet instead of a warning every tick.
                if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                    tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                }
                self.advance(routine, next).await;
            }
        }
    }

    /// Move a routine on without a wake, saying so if the write fails.
    async fn advance(&self, routine: &Routine, next: Option<DateTime<Utc>>) {
        if let Err(error) = self.schedule.advance_routine(&routine.id, next).await {
            tracing::warn!(%error, routine = %routine.name, "a routine's next time was not kept");
        }
    }

    /// Hand one wake to its conversation, and settle it when the turn ends.
    ///
    /// The ask is spawned rather than awaited: a conversation whose queue is full would
    /// otherwise hold every other timer in the database behind it. `running` is written first,
    /// so the next tick does not hand the same wake out again while it waits.
    async fn dispatch(&self, wake: Pending) {
        if let Err(error) = self.schedule.running(&wake.id).await {
            tracing::warn!(%error, wake = %wake.id, "a wake could not be taken");
            return;
        }
        let schedule = self.schedule.clone();
        let inbox = Arc::clone(&self.inbox);
        let poster = Arc::clone(&self.poster);
        tokio::spawn(async move {
            let arrival = Arrival {
                message_id: None,
                person: None,
                text: wake.text.clone(),
                addressed: true,
            };
            let asked = inbox.ask(ContextId::from(wake.place.clone()), arrival).await;
            let reply = match asked {
                Ok(reply) => reply,
                Err(error) => {
                    tracing::warn!(%error, place = %wake.place, "a wake found no open context");
                    settle(&schedule, &wake.id, Outcome::Failed).await;
                    return;
                }
            };
            let outcome = match reply.await {
                Ok(Ok(answer)) => {
                    let text = answer.text.trim();
                    if text.is_empty() {
                        Outcome::Silent
                    } else {
                        match poster.post(&wake.place, &answer.text).await {
                            Ok(_) => {}
                            Err(error) => tracing::warn!(
                                %error,
                                place = %wake.place,
                                wake = %wake.id,
                                "a wake was answered and the answer could not be said"
                            ),
                        }
                        Outcome::Answered
                    }
                }
                Ok(Err(error)) => {
                    tracing::warn!(%error, wake = %wake.id, "a wake's turn failed");
                    Outcome::Failed
                }
                Err(_) => {
                    tracing::warn!(wake = %wake.id, "a wake's turn went away without an answer");
                    Outcome::Failed
                }
            };
            settle(&schedule, &wake.id, outcome).await;
        });
    }
}

/// Record a wake's outcome, saying so if the write fails.
async fn settle(schedule: &Schedule, wake: &str, outcome: Outcome) {
    if let Err(error) = schedule.finished(wake, outcome).await {
        tracing::warn!(%error, %wake, "a wake's end was not kept");
    }
}

/// Whether a firing that came due at `due` is still worth making at `now`.
///
/// A tick that is a second late makes up the firing; one that is a minute late, because the
/// process was not running, settles it instead. The rule is a function so it can be tested
/// without a clock.
fn should_fire(due: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    now - due <= LATE
}

/// The first firing after `now`, stepping `every_ms` from `at`.
///
/// Stepping from the scheduled time rather than from `now` keeps a routine on its grid when a
/// tick is late; a routine that fell far behind skips the firings it missed rather than
/// queueing them, which is what a person expects from a calendar alarm.
fn next_after(at: DateTime<Utc>, every_ms: i64, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let step = TimeDelta::milliseconds(every_ms.max(SHORTEST));
    let mut next = at + step;
    let mut guard = 0;
    while next <= now {
        next += step;
        guard += 1;
        if guard > 10_000 {
            return None;
        }
    }
    Some(next)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().expect("a time")
    }

    #[test]
    fn a_routine_steps_from_its_grid_and_skips_what_it_missed() {
        let now = at("2026-12-11T12:00:00Z");
        // On time: the next step.
        assert_eq!(
            next_after(at("2026-12-11T12:00:00Z"), 60_000, now),
            Some(at("2026-12-11T12:01:00Z"))
        );
        // Ten minutes behind: one firing now, not ten.
        assert_eq!(
            next_after(at("2026-12-11T11:50:00Z"), 60_000, now),
            Some(at("2026-12-11T12:01:00Z"))
        );
    }

    /// A platform that records what it was asked to say.
    struct Echo {
        said: Mutex<Vec<(String, String)>>,
    }

    #[async_trait::async_trait]
    impl Platform for Echo {
        fn name(&self) -> &'static str {
            "discord"
        }

        async fn run(
            &self,
            _wire: Arc<crate::wire::Wire>,
            _stop: Stop,
        ) -> Result<(), crate::platforms::Error> {
            Ok(())
        }

        async fn send(&self, to: &str, text: &str) -> Result<String, crate::platforms::Error> {
            self.said
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((to.to_string(), text.to_string()));
            Ok(format!("{to}/1"))
        }
    }

    #[tokio::test]
    async fn a_wakes_answer_is_posted_by_the_platform_that_owns_the_place() {
        let echo = Arc::new(Echo {
            said: Mutex::new(Vec::new()),
        });
        let platforms: Vec<Arc<dyn Platform>> = vec![Arc::clone(&echo) as Arc<dyn Platform>];
        let poster = Poster::new(&platforms);
        poster
            .post("discord:#123", "standup time")
            .await
            .expect("the platform says it");
        assert_eq!(
            echo.said.lock().unwrap().clone(),
            [("#123".to_string(), "standup time".to_string())],
            "the address loses its platform prefix and the text is posted as the answer"
        );
    }

    #[tokio::test]
    async fn a_place_no_platform_owns_says_so() {
        let platforms: Vec<Arc<dyn Platform>> = Vec::new();
        let poster = Poster::new(&platforms);
        let error = poster
            .post("discord:#123", "hi")
            .await
            .expect_err("no platform");
        assert!(error.contains("discord"), "{error}");
        let error = poster.post("room", "hi").await.expect_err("not an address");
        assert!(error.contains("address"), "{error}");
    }

    #[test]
    fn a_firing_that_is_very_late_is_settled_not_replayed() {
        let now = at("2026-12-11T12:00:00Z");
        // A tick a few seconds late still fires.
        assert!(should_fire(at("2026-12-11T11:59:30Z"), now));
        // A process that was down for two minutes does not replay it.
        assert!(!should_fire(at("2026-12-11T11:58:00Z"), now));
    }

    #[test]
    fn a_zero_interval_does_not_spin() {
        let now = at("2026-12-11T12:00:00Z");
        assert_eq!(
            next_after(at("2026-12-11T12:00:00Z"), 0, now),
            Some(at("2026-12-11T12:00:01Z"))
        );
    }
}
