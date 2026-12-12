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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::{MissedTickBehavior, interval};
use tsukuyomi_core::Error;
use tsukuyomi_store::schedule::{Outcome, Pending, Routine, Schedule};

use crate::channels::{Arrival, ContextId, Inbox};
use crate::cron::Cron;
use crate::platforms::{Platform, Stop, stopped};
use crate::scheduler::{CronTrigger, NatsTrigger};

/// Which engine computes cron fires; see `crate::scheduler`.
///
/// `DbPoll` is the clock as it always was. `Nats` adds a JetStream fire
/// consumer beside the tick and turns cron *due* rows off: under `Nats` a
/// cron routine's `next_at` is a mirror of the server's schedule, never a
/// trigger, so the tick must not fire it a second time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Backend {
    /// The clock polls cron routines and computes next fires itself.
    DbPoll,
    /// NATS MessageScheduler fires cron routines; the clock consumes.
    #[default]
    Nats,
}

impl Backend {
    /// The name config and logs write.
    pub fn name(&self) -> &'static str {
        match self {
            Backend::DbPoll => "db_poll",
            Backend::Nats => "nats",
        }
    }
}

/// How often the clock looks. A timer is late by at most this, which is under what anyone
/// asking for a reminder can tell, and one query per second is nothing beside a turn.
const TICK: Duration = Duration::from_secs(1);
/// How many due rows one tick takes. A backlog is worked off a batch at a time rather than in
/// one unbounded read.
const BATCH: usize = 32;
/// The least a routine may repeat by: a zero or negative interval would spin.
const SHORTEST: i64 = 1_000;
/// How often the tick reconciles cron holders into the schedules stream.
///
/// Once at startup, then at most this often: often enough that a holder a
/// tool failed to publish converges within a minute, rare enough that the
/// stream is not churned and a snapshot cannot race a disarm within the
/// same second. Startup is a reconcile too, so the first tick after start
/// does not need one.
const RECONCILE_EVERY: TimeDelta = TimeDelta::seconds(60);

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
    /// How sends are recorded before they are made (see
    /// `crate::platforms::Sending`).
    sending: crate::platforms::Sending,
}

impl Poster {
    /// The platforms a wake may speak on.
    pub fn new(platforms: &[Arc<dyn Platform>]) -> Self {
        Self::with_sending(platforms, crate::platforms::Sending::new(None))
    }

    /// The same, recording every post through `sending` first.
    pub fn with_sending(
        platforms: &[Arc<dyn Platform>],
        sending: crate::platforms::Sending,
    ) -> Self {
        Self {
            platforms: platforms
                .iter()
                .map(|platform| (platform.name().to_string(), Arc::clone(platform)))
                .collect(),
            sending,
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
        self.sending
            .send(platform, place, to, text)
            .await
            .map_err(|error| format!("`{name}` could not say it at `{to}`: {error}"))
    }
}

/// The timetable, the inbox its wakes run through, and the places their answers go.
pub struct Scheduler {
    schedule: Schedule,
    inbox: Arc<dyn Inbox>,
    poster: Arc<Poster>,
    /// Who computes cron fires, and the NATS trigger when that is NATS.
    backend: Backend,
    trigger: Option<Arc<NatsTrigger>>,
    /// When holders were last reconciled into the stream; `None` has not
    /// reconciled yet. In-process only: a restart reconciles at startup
    /// regardless, so nothing is lost by forgetting it.
    reconciled: Mutex<Option<DateTime<Utc>>>,
}

impl Scheduler {
    /// A clock over `schedule`, delivering wakes to `inbox` and posting answers through
    /// `poster`, firing cron by `backend`.
    pub fn new(
        schedule: Schedule,
        inbox: Arc<dyn Inbox>,
        poster: Arc<Poster>,
        backend: Backend,
        trigger: Option<Arc<NatsTrigger>>,
    ) -> Self {
        Self {
            schedule,
            inbox,
            poster,
            backend,
            trigger,
            reconciled: Mutex::new(None),
        }
    }

    /// Whether holders should be republished at `now`: never yet, or at
    /// least [`RECONCILE_EVERY`] since the last pass. Taking the slot here
    /// means two ticks racing cannot both reconcile.
    fn due_to_reconcile(&self, now: DateTime<Utc>) -> bool {
        let mut last = self
            .reconciled
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if last.is_some_and(|at| now - at < RECONCILE_EVERY) {
            return false;
        }
        *last = Some(now);
        true
    }

    /// The trigger the tools mirror cron routines into, when there is one.
    pub fn cron_trigger(&self) -> Option<Arc<dyn CronTrigger>> {
        self.trigger
            .as_ref()
            .map(|trigger| trigger.clone() as Arc<dyn CronTrigger>)
    }

    /// Run until `stop` turns true.
    ///
    /// A failure is logged and the next tick tries again: a database that is briefly away must
    /// not stop the clock, and a tick that keeps failing says so every second rather than
    /// silently.
    pub async fn run(self: Arc<Self>, mut stop: Stop) {
        // Wakes a previous process was running when it died go back in the queue. One process
        // owns a bot, so nothing else can be running them.
        match self.schedule.requeue().await {
            Ok(0) => {}
            Ok(requeued) => tracing::info!(requeued, "wakes a stopped process left were requeued"),
            Err(error) => tracing::warn!(%error, "the wake queue could not be replayed"),
        }
        // Holders converge once at start; after that the tick reconciles at
        // most once a minute (see `tick`), never per-second — a per-tick
        // republish would churn the stream and could resurrect a holder
        // whose disarm raced the snapshot it read.
        if self.backend == Backend::Nats {
            self.reconcile().await;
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

    /// Run the NATS fire consumer until `stop` turns true: each fire becomes
    /// a wake row (or a settled miss), then the usual dispatch.
    ///
    /// Separate from [`run`](Self::run) so the db tick and the bus consumer
    /// fail independently: a bus that is down costs cron fires, never the
    /// timers and interval routines the tick still owns.
    pub async fn run_fires(self: Arc<Self>, mut stop: Stop) {
        let Some(trigger) = &self.trigger else {
            return;
        };
        let consumer = match trigger.fires().await {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::warn!(%error, "the cron fire consumer could not be made");
                return;
            }
        };
        loop {
            tokio::select! {
                _ = stopped(&mut stop) => break,
                fetched = consumer.fetch().max_messages(8).expires(Duration::from_secs(30)).messages() => {
                    match fetched {
                        Ok(mut messages) => {
                            use futures::StreamExt;
                            while let Some(message) = messages.next().await {
                                match message {
                                    Ok(message) => self.on_fire(message).await,
                                    Err(error) => tracing::warn!(%error, "a cron fire could not be read"),
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, "fetching cron fires failed");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        }
    }

    /// One NATS fire: mirror its next time, then wake or settle.
    ///
    /// The fire's scheduled instant is the routine row's mirrored `next_at`
    /// (the server stamps the *following* fire in `Nats-Schedule-Next`; this
    /// fire was due at what the mirror already held). Older than
    /// [`crate::scheduler::STALE_AFTER`] by the time it is read, the firing
    /// was missed while down: advance the mirror, make no wake — the pots
    /// rule, enforced here because the server fires recovered schedules
    /// immediately. The message is acked either way: its content is now
    /// rows, and a redelivery would wake twice.
    async fn on_fire(&self, message: nats::jetstream::Message) {
        let header = |name: &str| {
            message
                .headers
                .as_ref()
                .and_then(|headers| headers.get(name))
                .map(|value| value.as_str().to_string())
        };
        let id = header("X-Routine-Id");
        let next_at = header("Nats-Schedule-Next")
            .and_then(|value| DateTime::parse_from_rfc3339(&value).ok())
            .map(|at| at.with_timezone(&Utc));
        let now = Utc::now();
        let settled = async {
            let Some(id) = id.as_deref() else {
                tracing::warn!(subject = %message.subject, "a cron fire named no routine");
                return;
            };
            let Some(routine) = self.schedule.routine_by_id(id).await.ok().flatten() else {
                tracing::warn!(routine = id, "a cron fire's routine is gone");
                return;
            };
            // The fire was due at what the mirror held before it arrived;
            // that instant — never a guess — is what staleness is judged by.
            let scheduled = match routine.next_at {
                Some(at) => at,
                None => {
                    // No mirror at all: nothing to judge staleness by, so
                    // this fire settles rather than waking on a guess.
                    tracing::warn!(routine = %routine.name, "a cron fire arrived with no mirrored next time; it settles");
                    return;
                }
            };
            // Mirror what the server says comes next. A missing or
            // unparseable header leaves the mirror as it stands — writing
            // NONE would clear it and make every later fire read as fresh,
            // which is the staleness rule silently off.
            let mirrored = match next_at {
                Some(next) => {
                    if let Err(error) =
                        self.schedule.advance_routine(&routine.id, Some(next)).await
                    {
                        tracing::warn!(%error, routine = %routine.name, "a fire's next time was not kept");
                    }
                    Some(next)
                }
                None => {
                    tracing::warn!(
                        routine = %routine.name,
                        "a cron fire carried no readable Nats-Schedule-Next; its next time mirror is unchanged"
                    );
                    routine.next_at
                }
            };
            if !crate::scheduler::fresh(scheduled, now) {
                tracing::info!(
                    routine = %routine.name,
                    late_seconds = (now - scheduled).num_seconds(),
                    "a cron fire arrived after its minute and was settled, not woken on"
                );
                return;
            }
            let (Some(place), Some(note)) = (&routine.place, &routine.note) else {
                tracing::warn!(routine = %routine.name, "a cron routine has no place or note to wake with");
                return;
            };
            if self.schedule.routine_busy(&routine.id).await.unwrap_or(false) {
                tracing::info!(routine = %routine.name, "a cron routine's last firing has not finished; this fire settles");
                return;
            }
            // The wake, its run row and the cleared failing flag, of one
            // piece — the same write the db tick makes. `fire_routine`
            // writes `next_at` too, with the mirrored value (or the old
            // mirror when the header was unreadable), never NONE from a
            // missing header.
            if let Err(error) = self
                .schedule
                .fire_routine(&routine.id, place, note, mirrored)
                .await
            {
                tracing::warn!(%error, routine = %routine.name, "a cron fire made no wake");
                let _ = self.schedule.routine_failed(&routine.id, None).await;
            }
        };
        settled.await;
        if let Err(error) = message.ack().await {
            tracing::warn!(%error, "a cron fire could not be acked");
        }
    }

    /// Republish every cron routine's holder, so a bus that was down (or a
    /// stream that was recreated) converges back to the rows: the server
    /// rollups each subject, so republishing is idempotent.
    async fn reconcile(&self) {
        let Some(trigger) = &self.trigger else {
            return;
        };
        // Stamp first: the pass that just ran is the last one, whoever
        // asked (`run` at startup, `tick` on its minute).
        *self
            .reconciled
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Utc::now());
        let routines = match self.schedule.routines().await {
            Ok(routines) => routines,
            Err(error) => {
                tracing::warn!(%error, "cron routines could not be read for reconcile");
                return;
            }
        };
        for routine in routines.iter().filter(|routine| routine.cron.is_some()) {
            if let Err(error) = trigger.arm(routine).await {
                tracing::warn!(%error, routine = %routine.name, "a cron routine's holder was not published");
            }
        }
    }

    /// One look, for a caller that wants to see what it does.
    pub async fn once(&self) -> Result<(), Error> {
        self.tick().await
    }

    /// One look: what is due, then what is waiting.
    ///
    /// Under the `nats` backend the tick still owns timers, interval
    /// routines and dispatch, and reconciles cron holders; it does not fire
    /// cron routines itself — their `next_at` is a mirror, and firing from
    /// it would double every wake the server sends.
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
            match self.backend {
                Backend::DbPoll => self.fire_routine(&routine, now).await,
                Backend::Nats if routine.cron.is_none() => {
                    self.fire_routine(&routine, now).await
                }
                Backend::Nats => {}
            }
        }
        // Reconcile at most once a minute, not per tick: republishing every
        // holder every second churns the stream, and a snapshot read just
        // before a disarm would resurrect the holder it was stopping.
        // Arm-time failures are covered by the next minute's pass.
        if self.backend == Backend::Nats && self.due_to_reconcile(now) {
            self.reconcile().await;
        }
        for wake in self.schedule.pending(BATCH).await? {
            self.dispatch(wake).await;
        }
        Ok(())
    }

    /// One routine firing: its wake, its run row, and its next time.
    async fn fire_routine(&self, routine: &Routine, now: DateTime<Utc>) {
        let next = routine_next(routine, now);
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

/// A routine's next firing after this one, by whichever rule it repeats by.
///
/// A cron routine's next time is computed from its expression in its stored
/// zone (`None` is this machine's, resolved now so a zone change shows at
/// the next firing), strictly after `now` — the firing being settled is at
/// or before `now`, so the next one is the first wall-clock time still to
/// come. An expression that no longer parses, a zone name that no longer
/// resolves, or a time that never comes settles the routine to `None`
/// (stopped) with one warning, rather than firing in UTC by mistake.
fn routine_next(routine: &Routine, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if let Some(expression) = &routine.cron {
        return match Cron::parse(expression) {
            Ok(cron) => match cron.next_after(now, routine.tz.as_deref()) {
                Some(next) => Some(next),
                None => {
                    tracing::warn!(
                        routine = %routine.name,
                        %expression,
                        tz = ?routine.tz,
                        "this cron routine's time never comes; it fires no more"
                    );
                    None
                }
            },
            Err(problem) => {
                tracing::warn!(
                    routine = %routine.name,
                    %expression,
                    %problem,
                    "this cron routine no longer parses; it fires no more"
                );
                None
            }
        };
    }
    match routine.every_ms {
        Some(every) => next_after(routine.next_at.unwrap_or(now), every, now),
        None => None,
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

    fn routine(cron: Option<&str>, tz: Option<&str>, every_ms: Option<i64>) -> Routine {
        Routine {
            id: "routine:test".to_string(),
            name: "test".to_string(),
            place: Some("discord:#123".to_string()),
            note: Some("wake".to_string()),
            every_ms,
            next_at: Some(at("2026-12-11T09:00:00Z")),
            failing: false,
            cron: cron.map(str::to_string),
            tz: tz.map(str::to_string),
        }
    }

    #[test]
    fn a_cron_routines_next_firing_is_by_its_wall_clock() {
        let now = at("2026-12-11T09:00:00Z");
        // Weekdays at nine, in Tokyo: Friday 2026-12-11 09:00Z is already
        // 18:00 there, so the next firing is Monday 09:00 JST = 00:00Z.
        assert_eq!(
            routine_next(&routine(Some("0 9 * * 1-5"), Some("Asia/Tokyo"), None), now),
            Some(at("2026-12-14T00:00:00Z"))
        );
        // The same expression in UTC at 09:00Z sharp: strictly after, so
        // Monday 09:00Z.
        assert_eq!(
            routine_next(&routine(Some("0 9 * * 1-5"), Some("UTC"), None), now),
            Some(at("2026-12-14T09:00:00Z"))
        );
    }

    #[test]
    fn a_cron_routine_that_never_comes_or_no_longer_parses_stops() {
        let now = at("2026-12-11T09:00:00Z");
        assert_eq!(
            routine_next(&routine(Some("0 0 31 2 *"), Some("UTC"), None), now),
            None
        );
        assert_eq!(
            routine_next(&routine(Some("not a cron"), Some("UTC"), None), now),
            None
        );
        assert_eq!(
            routine_next(&routine(Some("0 9 * * *"), Some("Mars/Olympus"), None), now),
            None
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
