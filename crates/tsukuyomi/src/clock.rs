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

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::{MissedTickBehavior, interval};
use tsukuyomi_core::Error;
use tsukuyomi_store::schedule::{Pending, Routine, Schedule};

use crate::channels::{Arrival, ContextId, Inbox};
use crate::platforms::{Stop, stopped};

/// How often the clock looks. A timer is late by at most this, which is under what anyone
/// asking for a reminder can tell, and one query per second is nothing beside a turn.
const TICK: Duration = Duration::from_secs(1);
/// How many due rows one tick takes. A backlog is worked off a batch at a time rather than in
/// one unbounded read.
const BATCH: usize = 32;
/// The least a routine may repeat by: a zero or negative interval would spin.
const SHORTEST: i64 = 1_000;

/// The timetable, and the inbox its wakes run through.
pub struct Scheduler {
    schedule: Schedule,
    inbox: Arc<dyn Inbox>,
}

impl Scheduler {
    /// A clock over `schedule`, delivering wakes to `inbox`.
    pub fn new(schedule: Schedule, inbox: Arc<dyn Inbox>) -> Self {
        Self { schedule, inbox }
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
        match (&routine.place, &routine.note) {
            (Some(place), Some(note)) => match self.schedule.wake(place, note, "timer", None).await
            {
                Ok(wake) => {
                    if let Err(error) = self.schedule.routine_ran(&routine.id, &wake).await {
                        tracing::warn!(%error, routine = %routine.name, "a routine ran and its run was not kept");
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, routine = %routine.name, "a routine came due and made no wake")
                }
            },
            _ => tracing::warn!(
                routine = %routine.name,
                "a routine needs a place and a note to wake anyone; this one has not both"
            ),
        }
        if let Err(error) = self.schedule.advance_routine(&routine.id, next).await {
            tracing::warn!(%error, routine = %routine.name, "a routine's next time was not kept");
        }
    }

    /// Hand one wake to its conversation, and settle it when the turn ends.
    async fn dispatch(&self, wake: Pending) {
        if let Err(error) = self.schedule.running(&wake.id).await {
            tracing::warn!(%error, wake = %wake.id, "a wake could not be taken");
            return;
        }
        let arrival = Arrival {
            message_id: None,
            person: None,
            text: wake.text.clone(),
            addressed: true,
        };
        let asked = self
            .inbox
            .ask(ContextId::from(wake.place.clone()), arrival)
            .await;
        let reply = match asked {
            Ok(reply) => reply,
            Err(error) => {
                tracing::warn!(%error, %wake.place, "a wake found no open context");
                let _ = self.schedule.finished(&wake.id, false).await;
                return;
            }
        };
        let schedule = self.schedule.clone();
        let id = wake.id.clone();
        tokio::spawn(async move {
            let answered = match reply.await {
                Ok(Ok(answer)) => !answer.text.trim().is_empty(),
                _ => false,
            };
            if let Err(error) = schedule.finished(&id, answered).await {
                tracing::warn!(%error, wake = %id, "a wake's end was not kept");
            }
        });
    }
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

    #[test]
    fn a_zero_interval_does_not_spin() {
        let now = at("2026-12-11T12:00:00Z");
        assert_eq!(
            next_after(at("2026-12-11T12:00:00Z"), 0, now),
            Some(at("2026-12-11T12:00:01Z"))
        );
    }
}
