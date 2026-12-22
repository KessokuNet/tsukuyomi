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

use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::{MissedTickBehavior, interval};
use tracing::Instrument;
use tsukuyomi_core::Error;
use tsukuyomi_store::schedule::{Outcome, Pending, Routine, Schedule};

use crate::channels::{ContextId, Inbox, Message, Part, parts_text, says_nothing};
use crate::cron::Cron;
use crate::platforms::{Platform, Stop, stopped};
use crate::scheduler::{CronTrigger, NatsTrigger};

/// A routine firing as a trace occurrence: the routine's facts plus
/// the outcome this firing ended in, as one `routine.*` event under a
/// one-shot `routine` episode (the layer makes the episode). Extra
/// fields (a late count, a started task/child id, an `error`) ride at
/// the call site.
macro_rules! routine_event {
    ($routine:expr, $span:literal, $outcome:expr) => {
        tracing::event!(name: $span, target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "routine", trace.conversation = $routine.place.as_deref().unwrap_or_default(), routine.id = $routine.id.as_str(), routine.name = $routine.name.as_str(), routine.kind = $routine.kind_of(), routine.outcome = $outcome, error = "")
    };
    ($routine:expr, $span:literal, $outcome:expr, $($extra:tt)*) => {
        tracing::event!(name: $span, target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "routine", trace.conversation = $routine.place.as_deref().unwrap_or_default(), routine.id = $routine.id.as_str(), routine.name = $routine.name.as_str(), routine.kind = $routine.kind_of(), routine.outcome = $outcome, $($extra)*)
    };
}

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
/// burst: the firings that came due while nobody was listening are settled, not replayed;
/// A tick that is a second or two late still fires.
const LATE: TimeDelta = TimeDelta::seconds(60);

/// How long a command run may take when its routine gives no timeout: the
/// default, and the bound a stored `timeout_ms` of 0 (a row
/// written by an older caller, where 0 meant no limit) takes here — a
/// command run is never unbounded.
const DEFAULT_TIMEOUT_MS: i64 = 10 * 60_000;
/// What is kept of a command's output, its bounds: its last lines, at most
/// this many and this many characters.
const OUTPUT_LINES: usize = 20;
const OUTPUT_CHARS: usize = 4_000;
/// How long a timed-out command is given to die after being stopped, before
/// its run settles as `timeout` whatever it is doing (`HALT_MS`).
const HALT: Duration = Duration::from_secs(5);

/// Where a wake's answer is said, when the turn ended — and where a chat
/// turn's progress is said, while it runs.
///
/// A turn's answer reaches Discord because the Discord wire answers the request it sent. A
/// wake has no such request: the clock asked, not a person. So the answer is posted to the
/// place by the platform that owns it — the part of `discord:#123` before the colon — which is
/// what makes a reminder a reminder rather than a sentence written to nobody.
///
/// The same poster carries progress for the turns themselves
/// ([`crate::channels::ProgressPoster`]): the hub asks it to say each
/// completed step at the turn's context, and it says it through the same
/// record-before-send path ([`crate::platforms::Sending`]) as a wake's
/// answer. A wake's own turn therefore shows its steps at its place
/// ahead of the one answer message the clock posts when it settles;
/// that final message keeps its exact shape, here and everywhere. Only
/// a root-context turn's progress is said there — a spawned task's is
/// not (see the `ProgressPoster` impl below).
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

    /// Say `parts` at `place`: a wake's answer with its file parts attached
    /// where the platform can attach them (see [`Platform::send_parts`]).
    /// Recorded, like [`Poster::post`], as the parts' text projection.
    pub async fn post_parts(&self, place: &str, parts: &[Part]) -> Result<String, String> {
        let (name, to) = self.route(place)?;
        let platform = &self.platforms[name];
        self.sending
            .send_parts(platform, place, to, parts)
            .await
            .map_err(|error| format!("`{name}` could not say it at `{to}`: {error}"))
    }

    /// Whether `place`'s platform takes progress messages at all: it owns
    /// the place and says it can be spoken in mid-turn (see
    /// [`Platform::posts_progress`]). Decided before anything is recorded,
    /// so a place that takes none leaves no trace in the outbox.
    fn progress_place(&self, place: &str) -> bool {
        match self.route(place) {
            Ok((name, _)) => self.platforms[name].posts_progress(),
            Err(_) => false,
        }
    }
}

#[async_trait::async_trait]
impl crate::channels::ProgressPoster for Poster {
    fn wants(&self, place: &str) -> bool {
        // Only a root-context turn may post progress to its channel: a
        // place that is its own root (`discord:#123`, `terminal:kaguya`).
        // A spawned task turns in a `<parent>/<ulid>` sub-context (any
        // deeper one likewise, `parent_place(place) != place`): the
        // person reading the main channel gets only noise and duplication
        // from its mid-work narration there, and the task's result already
        // reaches its parent via the settled-row wake. So a sub-context
        // gets no chat watcher at all — its fragments still record as
        // trace spans and still stream to real watchers (`/trace`).
        crate::tasks::parent_place(place) == place && self.progress_place(place)
    }

    /// Say one step's progress at `place`, whole. Best-effort by contract:
    /// a platform that cannot say it — over a length limit, down, refusing
    /// the place — costs a warning naming the place, and nothing else:
    /// never the turn, never its answer, never a retry.
    async fn progress(&self, place: &str, text: &str) {
        // Defensive counterpart to `wants`, for a caller that did not ask:
        // a sub-context's progress is dropped here too, before `post` —
        // so it is neither said nor recorded (`Sending` records inside
        // `post`, and is never reached).
        if crate::tasks::parent_place(place) != place {
            return;
        }
        if says_nothing(text) || !self.progress_place(place) {
            return;
        }
        if let Err(error) = self.post(place, text).await {
            tracing::warn!(%error, place, "a progress message was dropped");
        }
    }
}

/// One running command's stop signal: set by [`RunningCommands::request_stop`],
/// watched by the runner beside its timeout, so a stop by hand takes the same
/// process-group kill a timeout does and settles the run `stopped` — the
/// process is really ended, never merely marked.
struct StopSignal {
    stopped: AtomicBool,
    notify: tokio::sync::Notify,
}

impl StopSignal {
    fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn request(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
}

/// The command runs this process is executing, by `routine_run` id: what a
/// caller's stop (`job_stop`, in `wake_tools`) signals. A run started by
/// another process is not in here — after a restart its row is settled
/// `stopped` at start (`settle_running_runs`) — so `request_stop` saying
/// `false` is the honest answer to "can this be stopped from here", and
/// callers must not pretend otherwise.
#[derive(Default)]
pub struct RunningCommands {
    runs: Arc<Mutex<HashMap<String, Arc<StopSignal>>>>,
}

impl RunningCommands {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `run` before its command is spawned, so a stop that lands
    /// in that gap is seen by the runner's first check rather than lost.
    fn register(&self, run: &str) -> Arc<StopSignal> {
        let signal = Arc::new(StopSignal::new());
        self.runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(run.to_string(), Arc::clone(&signal));
        signal
    }

    /// Signal the command running as `run` to stop, process group and all,
    /// as its timeout would. Answers whether such a run is executing here.
    pub fn request_stop(&self, run: &str) -> bool {
        let signal = self
            .runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(run)
            .map(Arc::clone);
        match signal {
            Some(signal) => {
                signal.request();
                true
            }
            None => false,
        }
    }

    /// Forget `run`, once its end has been settled (or tried).
    fn finish(&self, run: &str) {
        self.runs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run);
    }
}

/// The timetable, the inbox its wakes run through, and the places their answers go.
pub struct Scheduler {
    schedule: Schedule,
    inbox: Arc<dyn Inbox>,
    poster: Arc<Poster>,
    /// The task runner a brief-carrying routine firing starts a task
    /// through (0021); `None` keeps every firing a note wake, as before.
    tasks: Option<Arc<crate::tasks::TaskTools>>,
    /// The model brief-carrying routine firings start their tasks on:
    /// the bot's configured `provider/model`, never a hardcoded dummy.
    tasks_model: String,
    /// Every configured profile's `provider/model`, by profile name
    /// (0028): what a routine's stored `profile` resolves to at fire
    /// time, through the same `Config::profile_named` resolution the
    /// bot's own profile uses. Empty when no resolver was wired — every
    /// named profile then falls back to `tasks_model` with a warning.
    profile_models: BTreeMap<String, String>,
    /// Who starts an ephemeral child session for a brief-carrying firing
    /// with no place to fork a task from (see `crate::children`); `None`
    /// settles such a firing as failing rather than pretending a child ran.
    child_starter: Option<Arc<dyn ChildStarter>>,
    /// Who computes cron fires, and the NATS trigger when that is NATS.
    backend: Backend,
    trigger: Option<Arc<NatsTrigger>>,
    /// When holders were last reconciled into the stream; `None` has not
    /// reconciled yet. In-process only: a restart reconciles at startup
    /// regardless, so nothing is lost by forgetting it.
    reconciled: Mutex<Option<DateTime<Utc>>>,
    /// How long one fire fetch may batch before yielding: 30s in
    /// deployment, near-zero in tests so a published fire is read promptly
    /// instead of at the batch's expiry. The test seam `Bus` has.
    fetch_expires: Duration,
    /// Where "now" comes from on the tick and fire paths: the wall clock
    /// in production, a test's fake in tests (see `with_now`). Every
    /// due-time decision in this module reads through it, so a test can
    /// step time past a due instant and tick once instead of waiting on
    /// real time. The long-running loop's pacing (`interval(TICK)`) and a
    /// command run's timeout stay real-time: they bound work, they do not
    /// decide what is due.
    now_fn: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    /// The command runs this process is executing, handed to the job tools
    /// (`job_stop`) beside `with_commands` so a stop reaches the runner:
    /// one registry, shared — a second one would answer stops for runs it
    /// is not executing.
    commands: Arc<RunningCommands>,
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
            tasks: None,
            tasks_model: "offline".to_string(),
            profile_models: BTreeMap::new(),
            child_starter: None,
            backend,
            trigger,
            reconciled: Mutex::new(None),
            fetch_expires: Duration::from_secs(30),
            now_fn: Arc::new(Utc::now),
            commands: Arc::new(RunningCommands::new()),
        }
    }

    /// Drive the tick paths' due-time decisions from `now_fn` instead of
    /// the wall clock (tests; see the field). Production never calls this,
    /// so an unwired clock reads `Utc::now` exactly as before.
    pub fn with_now(mut self, now_fn: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
        self.now_fn = Arc::new(now_fn);
        self
    }

    fn now(&self) -> DateTime<Utc> {
        (self.now_fn)()
    }

    /// Shorten the fire fetch batch (tests; see the field).
    pub fn with_fetch_expires(mut self, expires: Duration) -> Self {
        self.fetch_expires = expires;
        self
    }

    /// Share `commands` with the job tools: the registry `fire_command`
    /// registers every run in and `job_stop` signals through.
    pub fn with_commands(mut self, commands: Arc<RunningCommands>) -> Self {
        self.commands = commands;
        self
    }

    /// Start brief-carrying routine firings as tasks through `tasks`,
    /// on `model` (`provider/model`).
    pub fn with_tasks(mut self, tasks: Arc<crate::tasks::TaskTools>, model: &str) -> Self {
        self.tasks = Some(tasks);
        self.tasks_model = model.to_string();
        self
    }

    /// Resolve a routine's stored `profile` (0028) against `models`:
    /// name every configured profile with its `provider/model`.
    pub fn with_profile_models(mut self, models: BTreeMap<String, String>) -> Self {
        self.profile_models = models;
        self
    }

    /// Start placeless brief-carrying firings as ephemeral child sessions
    /// through `starter` (a placeful brief still starts a task, above).
    pub fn with_child_starter(mut self, starter: Arc<dyn ChildStarter>) -> Self {
        self.child_starter = Some(starter);
        self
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
        // Command runs a previous process was executing when it died settle
        // as `stopped`: nobody is running them, and a
        // row left `running` would keep its routine busy for ever.
        match self.schedule.settle_running_runs().await {
            Ok(0) => {}
            Ok(settled) => {
                tracing::info!(settled, "command runs a stopped process left were settled")
            }
            Err(error) => tracing::warn!(%error, "running command runs could not be settled"),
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
                fetched = consumer.fetch().max_messages(8).expires(self.fetch_expires).messages() => {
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
    /// was missed while down: advance the mirror, make no wake — the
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
        let now = self.now();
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
                    if let Err(error) = self.schedule.advance_routine(&routine.id, Some(next)).await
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
            // A held routine's holder should never have been armed, but a
            // fire already in flight settles here: the mirror above has
            // already moved on, and no wake is made.
            if !routine.enabled {
                tracing::info!(
                    routine = %routine.name,
                    "a cron fire arrived for a held routine; it settles"
                );
                routine_event!(routine, "routine.fire", "cron_held");
                return;
            }
            if !crate::scheduler::fresh(scheduled, now) {
                tracing::info!(
                    routine = %routine.name,
                    late_seconds = (now - scheduled).num_seconds(),
                    "a cron fire arrived after its minute and was settled, not woken on"
                );
                routine_event!(
                    routine,
                    "routine.fire",
                    "cron_stale",
                    routine.late_seconds = (now - scheduled).num_seconds()
                );
                return;
            }
            if self
                .schedule
                .routine_busy(&routine.id)
                .await
                .unwrap_or(false)
            {
                tracing::info!(routine = %routine.name, "a cron routine's last firing has not finished; this fire settles");
                routine_event!(routine, "routine.fire", "cron_busy");
                return;
            }
            // A command or child cron routine fires its payload on the
            // fire, through the same paths the tick uses; its next time is
            // already the mirrored one, which those paths keep.
            match routine.kind_of() {
                "run" => {
                    self.fire_command(&routine, mirrored).await;
                    return;
                }
                "child" => {
                    self.fire_child(&routine, mirrored).await;
                    return;
                }
                _ => {}
            }
            let (Some(place), Some(note)) = (&routine.place, &routine.note) else {
                tracing::warn!(routine = %routine.name, "a cron routine has no place or note to wake with");
                return;
            };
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
                routine_event!(
                    routine,
                    "routine.fire",
                    "cron_failed",
                    error = error.to_string().as_str()
                );
                let _ = self.schedule.routine_failed(&routine.id, None).await;
            } else {
                tracing::debug!(
                    routine = %routine.name,
                    routine_id = %routine.id,
                    kind = %routine.kind_of(),
                    next = ?mirrored,
                    "a cron fire made its wake"
                );
                routine_event!(routine, "routine.fire", "cron_woke");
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
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(self.now());
        let routines = match self.schedule.routines().await {
            Ok(routines) => routines,
            Err(error) => {
                tracing::warn!(%error, "cron routines could not be read for reconcile");
                return;
            }
        };
        for routine in routines
            .iter()
            .filter(|routine| routine.enabled && routine.cron.is_some())
        {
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
        let now = self.now();
        let timers = self.schedule.due_timers(now, BATCH).await?;
        let timers_len = timers.len();
        for timer in timers {
            match self
                .schedule
                .fire(&timer.id, &timer.place, &timer.text)
                .await
            {
                Ok(_) => {
                    tracing::event!(name: "timer.fired", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "timer", trace.conversation = timer.place.as_str(), timer.id = timer.id.as_str(), timer.place = timer.place.as_str(), timer.outcome = "fired", error = "");
                }
                Err(error) => {
                    tracing::warn!(%error, timer = %timer.id, "a timer came due and did not fire");
                    tracing::event!(name: "timer.fired", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "timer", trace.conversation = timer.place.as_str(), timer.id = timer.id.as_str(), timer.place = timer.place.as_str(), timer.outcome = "failed", error = error.to_string().as_str());
                }
            }
        }
        let routines = self.schedule.due_routines(now, BATCH).await?;
        tracing::debug!(
            backend = %self.backend.name(),
            due_timers = timers_len,
            due_routines = routines.len(),
            "clock tick"
        );
        for routine in routines {
            match self.backend {
                Backend::DbPoll => self.fire_routine(&routine, now).await,
                Backend::Nats if routine.cron.is_none() => self.fire_routine(&routine, now).await,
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
        let pending = self.schedule.pending(BATCH).await?;
        tracing::debug!(
            backend = %self.backend.name(),
            pending_wakes = pending.len(),
            "pending wakes handed off"
        );
        for wake in pending {
            self.dispatch(wake).await;
        }
        // Steers written by other processes for tasks this one runs land
        // here (0032): the owning process's tick is the delivery, within
        // a second of the write.
        if let Some(tasks) = &self.tasks
            && let Err(error) = tasks.deliver_pending_steers().await
        {
            tracing::warn!(%error, "pending task steers could not be delivered");
        }
        Ok(())
    }

    /// One routine firing: its wake, its run row, and its next time.
    async fn fire_routine(&self, routine: &Routine, now: DateTime<Utc>) {
        let next = routine_next(routine, now);
        // A held routine (0027) never fires: its due firing settles like a
        // missed one, and `due_routines` does not even surface it. The
        // guard stays for a fire that arrives by the other door.
        if !routine.enabled {
            tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                kind = %routine.kind_of(),
                next = ?next,
                "a held routine's firing settles without firing"
            );
            routine_event!(routine, "routine.fire", "held");
            self.advance(routine, next).await;
            return;
        }
        // A firing that came due while nobody was listening is settled, not made up.
        let due = routine.next_at.unwrap_or(now);
        if !should_fire(due, now) {
            tracing::info!(
                routine = %routine.name,
                late_seconds = (now - due).num_seconds(),
                "a routine's missed firing was settled rather than replayed"
            );
            tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                kind = %routine.kind_of(),
                due = ?due,
                next = ?next,
                late_seconds = (now - due).num_seconds(),
                "a routine's missed firing settles"
            );
            routine_event!(
                routine,
                "routine.fire",
                "missed",
                routine.late_seconds = (now - due).num_seconds()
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
                tracing::debug!(
                    routine = %routine.name,
                    routine_id = %routine.id,
                    kind = %routine.kind_of(),
                    next = ?next,
                    "a busy routine's firing is skipped"
                );
                routine_event!(routine, "routine.fire", "busy");
                self.advance(routine, next).await;
                return;
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%error, routine = %routine.name, "a routine's last firing could not be read");
            }
        }
        // By kind (0027): a brief starts a child, a command runs, the rest
        // wake with a note. A row `set_routine` wrote carries exactly one
        // payload, so this is a dispatch, not a precedence. A routine's
        // `profile` (0028) applies only where the firing itself starts
        // model work (`fire_child`); a note or command firing starts no
        // model run, so its wake turn runs under the place's normal
        // profile whatever the row carries.
        tracing::debug!(
            routine = %routine.name,
            routine_id = %routine.id,
            kind = %routine.kind_of(),
            next = ?next,
            has_place = routine.place.is_some(),
            "a routine firing dispatches by kind"
        );
        match routine.kind_of() {
            "child" => {
                self.fire_child(routine, next).await;
                return;
            }
            "run" => {
                self.fire_command(routine, next).await;
                return;
            }
            _ => {}
        }
        match (&routine.place, &routine.note) {
            (Some(place), Some(note)) => {
                match self
                    .schedule
                    .fire_routine(&routine.id, place, note, next)
                    .await
                {
                    Ok(_) => {
                        tracing::debug!(
                            routine = %routine.name,
                            routine_id = %routine.id,
                            kind = %routine.kind_of(),
                            next = ?next,
                            "a note routine firing made its wake"
                        );
                        routine_event!(routine, "routine.fire", "woke");
                    }
                    Err(error) => {
                        // One complaint per failure streak: the flag is what makes the second
                        // failure of the same run quiet, and a successful firing clears it.
                        if routine.failing {
                            tracing::debug!(%error, routine = %routine.name, "a routine failed again");
                        } else {
                            tracing::warn!(%error, routine = %routine.name, "a routine came due and made no wake");
                        }
                        routine_event!(
                            routine,
                            "routine.fire",
                            "failed",
                            error = error.to_string().as_str()
                        );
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
                } else {
                    tracing::debug!(
                        routine = %routine.name,
                        routine_id = %routine.id,
                        kind = %routine.kind_of(),
                        next = ?next,
                        "a routine failing again has no place or note to wake with"
                    );
                }
                // A routine that cannot fire is failing, not idle: the flag is what makes the
                // next attempt quiet instead of a warning every tick.
                routine_event!(
                    routine,
                    "routine.fire",
                    "no_place_or_note",
                    error = "a routine needs a place and a note to wake anyone"
                        .to_string()
                        .as_str()
                );
                if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                    tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                }
                self.advance(routine, next).await;
            }
        }
    }

    /// One child firing: start a child with the routine's brief.
    ///
    /// With a place and the task runner wired, the child is a task forked
    /// from that place (0021): durable, named in the firing row through
    /// `routine_started`, its end waking the place. Without a place to
    /// fork from — the shape an imported `--child` routine has
    /// (`place` NONE) — the
    /// child is an ephemeral session through the [`ChildStarter`]
    /// (`crate::children`): a fresh context per firing, the brief as its
    /// one arrival, settling `child` at once with the child's id. A
    /// starter that reports an earlier child still working
    /// ([`ChildStarted::Working`]) skips this firing:
    /// no run row is kept. With no starter wired the firing settles
    /// failing, naming the missing piece, rather than falling through to
    /// a note wake the routine does not carry.
    async fn fire_child(&self, routine: &Routine, next: Option<DateTime<Utc>>) {
        if let (Some(place), Some(brief)) = (&routine.place, &routine.brief)
            && let Some(tasks) = &self.tasks
        {
            // The one firing that starts model work itself: the routine's
            // profile (0028), resolved to the task's `provider/model`,
            // or the bot default when it named none — or named one that
            // does not resolve, which warns and falls back in the helper
            // rather than failing or skipping this firing.
            let (profile, model) = routine_task_model(
                &routine.name,
                routine.profile.as_deref(),
                &self.profile_models,
                &self.tasks_model,
            );
            tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                path = "durable_task",
                profile = ?routine.profile.as_deref(),
                resolved_profile = ?profile.as_deref(),
                model = %model,
                "a brief firing chose the durable task path"
            );
            match tasks
                .start_routine(&routine.id, place, brief, profile.as_deref(), &model)
                .await
            {
                Ok(task) => {
                    tracing::info!(routine = %routine.name, task = task.id, "a routine firing started a task");
                    routine_event!(
                        routine,
                        "routine.task",
                        "task_started",
                        task.id = task.id.as_str()
                    );
                    self.advance(routine, next).await;
                    if let Err(error) = self.schedule.routine_started(&routine.id, &task.id).await {
                        tracing::warn!(%error, routine = %routine.name, "a routine's start was not kept");
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, routine = %routine.name, "a routine firing could not start its task");
                    routine_event!(
                        routine,
                        "routine.task",
                        "task_failed",
                        error = error.to_string().as_str()
                    );
                    if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                        tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                    }
                    self.advance(routine, next).await;
                }
            }
            return;
        }
        let Some(brief) = routine.brief.as_deref() else {
            tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                kind = %routine.kind_of(),
                has_place = routine.place.is_some(),
                "a child firing has no brief; it settles without starting a child"
            );
            routine_event!(routine, "routine.child", "no_brief");
            self.advance(routine, next).await;
            return;
        };
        let Some(starter) = &self.child_starter else {
            if !routine.failing {
                tracing::warn!(
                    routine = %routine.name,
                    "a brief routine has no place to fork a task from and no child starter is wired; it cannot run"
                );
            } else {
                tracing::debug!(
                    routine = %routine.name,
                    routine_id = %routine.id,
                    kind = %routine.kind_of(),
                    has_place = routine.place.is_some(),
                    "a brief routine failing again has no child starter wired"
                );
            }
            routine_event!(
                routine,
                "routine.child",
                "no_starter",
                error = "no child starter is wired".to_string().as_str()
            );
            if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
            }
            self.advance(routine, next).await;
            return;
        };
        // An ephemeral child runs on the hub's one agent/model: the
        // [`ChildStarter`] seam carries no profile or model, and giving
        // it one it cannot honour would only pretend otherwise. A
        // resolved profile is therefore named as not applied here (an
        // unresolved one was already warned about by the helper); the
        // firing runs on the bot's default model either way.
        let (resolved_profile, _) = routine_task_model(
            &routine.name,
            routine.profile.as_deref(),
            &self.profile_models,
            &self.tasks_model,
        );
        tracing::debug!(
            routine = %routine.name,
            routine_id = %routine.id,
            path = "ephemeral_child",
            profile = ?routine.profile.as_deref(),
            resolved_profile = ?resolved_profile.as_deref(),
            has_place = routine.place.is_some(),
            "a brief firing chose the ephemeral child path"
        );
        if let (Some(wanted), Some(_)) = (&routine.profile, &resolved_profile) {
            tracing::warn!(
                routine = %routine.name,
                profile = %wanted,
                "a placeless brief routine's profile does not select a model for an ephemeral child; it runs on the bot's default model"
            );
        }
        match starter.start(&routine.name, brief).await {
            Ok(ChildStarted::Started(child)) => {
                tracing::info!(routine = %routine.name, child = %child, "a routine firing started a child session");
                routine_event!(
                    routine,
                    "routine.child",
                    "child_started",
                    child.id = child.as_str()
                );
                self.advance(routine, next).await;
                if let Err(error) = self.schedule.routine_started(&routine.id, &child).await {
                    tracing::warn!(%error, routine = %routine.name, "a routine's start was not kept");
                }
            }
            Ok(ChildStarted::Working(child)) => {
                tracing::info!(routine = %routine.name, child = %child, "a routine was skipped: its last child still works");
                routine_event!(
                    routine,
                    "routine.child",
                    "child_skipped_working",
                    child.id = child.as_str()
                );
                self.advance(routine, next).await;
            }
            Err(error) => {
                tracing::warn!(%error, routine = %routine.name, "a routine firing could not start its child");
                routine_event!(
                    routine,
                    "routine.child",
                    "child_failed",
                    error = error.to_string().as_str()
                );
                if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                    tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                }
                self.advance(routine, next).await;
            }
        }
    }

    /// One command firing: its `running` run row and next time first (so
    /// the routine is busy while the command runs and its next firing is
    /// already kept), then the command in a spawned task — a command may
    /// run for its whole timeout, and the tick that waits on it would hold
    /// every timer behind it. How it ends settles the row through
    /// `command_finished`: a success wakes with the output, a failure wakes
    /// once per streak (the `failing` flag), later failures of the streak
    /// settle their rows quietly until one succeeds.
    async fn fire_command(&self, routine: &Routine, next: Option<DateTime<Utc>>) {
        let Some(command) = routine.command.clone() else {
            tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                kind = %routine.kind_of(),
                "a command firing has no command; it settles without running"
            );
            routine_event!(routine, "command.fire", "no_command");
            return;
        };
        // A place is where the output wake goes; it is not what the
        // command runs for. A placeless routine — the shape
        // an imported `--run` routine has — still runs: its run row is the
        // record, and only the wake is dropped.
        let place = routine.place.clone();
        let run = match self.schedule.command_started(&routine.id, next).await {
            Ok(run) => run,
            Err(error) => {
                if routine.failing {
                    tracing::debug!(%error, routine = %routine.name, "a routine failed again");
                } else {
                    tracing::warn!(%error, routine = %routine.name, "a routine came due and its run row was not made");
                }
                routine_event!(
                    routine,
                    "command.fire",
                    "run_row_failed",
                    error = error.to_string().as_str()
                );
                if let Err(error) = self.schedule.routine_failed(&routine.id, None).await {
                    tracing::warn!(%error, routine = %routine.name, "a routine's failure was not kept");
                }
                return;
            }
        };
        tracing::info!(routine = %routine.name, %run, "a routine firing runs its command");
        tracing::debug!(
            routine = %routine.name,
            routine_id = %routine.id,
            %run,
            timeout_ms = routine.timeout_ms,
            has_place = place.is_some(),
            "a command firing started its run row"
        );
        let schedule = self.schedule.clone();
        let routine_id = routine.id.clone();
        let name = routine.name.clone();
        let timeout_ms = routine.timeout_ms;
        let failing = routine.failing;
        // Registered before the spawn, so a stop landing between the run
        // row and the command starting is seen by the runner, not lost
        // in the gap (and then faked as a stop that never happened).
        let commands = Arc::clone(&self.commands);
        let signal = commands.register(&run);
        let run_id = run.clone();
        // One `command` episode per run: started here, finished by the
        // spawned runner (instrumented with this span) with how the
        // command ended; the span dropping closes the episode.
        let command_span = tracing::debug_span!(
            target: crate::tracing::TRACE_TARGET,
            "command",
            trace.episode = true,
            trace.conversation = place.as_deref().unwrap_or_default(),
            routine.id = routine.id.as_str(),
            routine.name = routine.name.as_str(),
            routine.kind = routine.kind_of(),
            command.run = run.as_str(),
            command.timeout_ms = routine.timeout_ms,
            command.has_place = place.is_some(),
            error = tracing::field::Empty
        );
        tracing::event!(name: "command.started", target: crate::tracing::TRACE_TARGET, parent: &command_span, tracing::Level::DEBUG, routine.outcome = "started", command.run = run.as_str(), command.timeout_ms = routine.timeout_ms, command.has_place = place.is_some(), error = "");
        let command_record = command_span.clone();
        tokio::spawn(async move {
            let ended = run_command(&command, &name, timeout_ms, signal).await;
            let result = ended.result;
            let failed = ended.failed();
            // A success always wakes (its output is the news, and it ends a
            // failure streak); a failure wakes only the first time — when
            // the routine is not already failing — and the wake says the
            // later ones will not.
            // A run stopped by hand wakes no one (pots' rule for its
            // jobs): the caller who stopped it is told by the stop itself,
            // and a wake would report a failure nobody had.
            let wake = if ended.result == "stopped" {
                None
            } else {
                place.clone().filter(|_| !failed || !failing)
            }
            .map(|place| {
                let text = command_wake(&name, &command, timeout_ms, &ended, failed);
                (place, text)
            });
            let wake_ref = wake.as_ref().map(|(place, text)| (place.as_str(), text.as_str()));
            tracing::debug!(
                routine = %name,
                %run,
                result,
                exit_code = ?ended.exit_code,
                output_len = ended.output.len(),
                failed,
                wake_present = wake.is_some(),
                "a routine's command finished"
            );
            if failed {
                if failing {
                    tracing::debug!(routine = %name, result, "a routine's command failed again");
                } else {
                    tracing::warn!(routine = %name, result, "a routine's command failed");
                }
            }
            {
                if failed {
                    command_record.record("error", result);
                }
                let exit_code = ended.exit_code.map(i64::from).unwrap_or(-1);
                tracing::event!(name: "command.finished", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, command.run = run_id.as_str(), command.result = result, command.exit_code = exit_code, command.failed = failed, command.wake_present = wake.is_some(), command.output_len = ended.output.len() as i64, error = if failed { result } else { "" });
            }
            if let Err(error) = schedule
                .command_finished(
                    &run,
                    &routine_id,
                    result,
                    ended.exit_code.map(i64::from),
                    &ended.output,
                    wake_ref,
                    failed,
                )
                .await
            {
                tracing::warn!(%error, routine = %name, "a command run's end was not kept");
            }
            commands.finish(&run_id);
        }.instrument(command_span));
    }

    /// Move a routine on without a wake, saying so if the write fails.
    async fn advance(&self, routine: &Routine, next: Option<DateTime<Utc>>) {
        match self.schedule.advance_routine(&routine.id, next).await {
            Ok(()) => tracing::debug!(
                routine = %routine.name,
                routine_id = %routine.id,
                kind = %routine.kind_of(),
                previous = ?routine.next_at,
                next = ?next,
                "a routine's next time was advanced"
            ),
            Err(error) => {
                tracing::warn!(%error, routine = %routine.name, "a routine's next time was not kept")
            }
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
        tracing::debug!(
            wake = %wake.id,
            context = %wake.place,
            transition = "pending->running",
            "a pending wake was handed off"
        );
        // One `wake` episode per dispatch: fired here, posted and
        // settled by the spawned task below (instrumented with this
        // span); the span dropping closes the episode.
        let wake_span = tracing::debug_span!(
            target: crate::tracing::TRACE_TARGET,
            "wake",
            trace.episode = true,
            trace.conversation = wake.place.as_str(),
            wake.id = wake.id.as_str(),
            wake.place = wake.place.as_str(),
            error = tracing::field::Empty
        );
        tracing::event!(name: "wake.fire", target: crate::tracing::TRACE_TARGET, parent: &wake_span, tracing::Level::DEBUG, wake.id = wake.id.as_str(), wake.place = wake.place.as_str(), wake.transition = "pending->running", error = "");
        let wake_record = wake_span.clone();
        let schedule = self.schedule.clone();
        let inbox = Arc::clone(&self.inbox);
        let poster = Arc::clone(&self.poster);
        tokio::spawn(async move {
            let arrival = Message::say(wake.text.clone());
            let asked = inbox.ask(ContextId::from(wake.place.clone()), arrival).await;
            let reply = match asked {
                Ok(reply) => reply,
                Err(error) => {
                    tracing::warn!(%error, place = %wake.place, "a wake found no open context");
                    let why = error.to_string();
                    tracing::event!(name: "wake.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, wake.id = wake.id.as_str(), wake.outcome = "failed", error = why.as_str());
                    wake_record.record("error", why.as_str());
                    settle(&schedule, &wake.id, Outcome::Failed).await;
                    return;
                }
            };
            let outcome = match reply.await {
                Ok(Ok(answer)) => {
                    // An answer that says nothing — empty, or exactly
                    // `NO_REPLY` — settles the wake silent and posts nothing.
                    if says_nothing(&parts_text(&answer.parts)) {
                        Outcome::Silent
                    } else {
                        match poster.post_parts(&wake.place, &answer.parts).await {
                            Ok(_) => {
                                tracing::event!(name: "wake.posted", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, wake.id = wake.id.as_str(), wake.place = wake.place.as_str(), wake.parts = answer.parts.len() as i64, error = "");
                            }
                            Err(error) => {
                                tracing::warn!(
                                    %error,
                                    place = %wake.place,
                                    wake = %wake.id,
                                    "a wake was answered and the answer could not be said"
                                );
                                tracing::event!(name: "wake.posted", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, wake.id = wake.id.as_str(), wake.place = wake.place.as_str(), wake.parts = answer.parts.len() as i64, error = error.to_string().as_str());
                            }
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
            {
                let outcome_text = match outcome {
                    Outcome::Answered => "answered",
                    Outcome::Silent => "silent",
                    Outcome::Failed => "failed",
                };
                let why = if outcome == Outcome::Failed {
                    "the wake's turn failed"
                } else {
                    ""
                };
                tracing::event!(name: "wake.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, wake.id = wake.id.as_str(), wake.outcome = outcome_text, error = why);
                if outcome == Outcome::Failed {
                    wake_record.record("error", why);
                }
            }
            settle(&schedule, &wake.id, outcome).await;
        }.instrument(wake_span));
    }
}

/// What a brief firing that starts a task runs on, from the routine's
/// stored `profile` (0028): the `(profile, provider/model)` the task row
/// records. No profile, or a name `models` does not resolve, is the bot
/// default — the latter with a warning naming the routine and the
/// profile, because a routine that silently ran on another model would
/// be a misfire nobody could explain. Falling back, never failing, is
/// the point: a bad profile string must not skip a firing that a good
/// one would have run.
fn routine_task_model(
    routine: &str,
    profile: Option<&str>,
    models: &BTreeMap<String, String>,
    default_model: &str,
) -> (Option<String>, String) {
    match profile {
        None => (None, default_model.to_string()),
        Some(name) => match models.get(name) {
            Some(model) => (Some(name.to_string()), model.clone()),
            None => {
                tracing::warn!(
                    routine = %routine,
                    profile = %name,
                    "a routine names a profile that is not configured; its firing runs on the bot's default model"
                );
                (None, default_model.to_string())
            }
        },
    }
}

/// Who starts a brief routine's ephemeral child session, when no place
/// forks a task instead (see `fire_child`).
///
/// Given the routine's name and its brief: either a child was started
/// (its id), or an earlier child of the same routine still works (its
/// id), or starting failed with a reason. The routine name is the child's
/// identity for the still-works question.
#[async_trait::async_trait]
pub trait ChildStarter: Send + Sync + 'static {
    /// Start a child for `routine` with `brief`, or say why not.
    async fn start(&self, routine: &str, brief: &str) -> Result<ChildStarted, String>;
}

/// What starting a routine's child found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChildStarted {
    /// A child session started; its id (`child:<ulid>`, as the firing
    /// row's `child` link names it).
    Started(String),
    /// An earlier child of this routine still works; its id.
    Working(String),
}

/// Record a wake's outcome, saying so if the write fails.
async fn settle(schedule: &Schedule, wake: &str, outcome: Outcome) {
    tracing::debug!(%wake, outcome = ?outcome, "a wake settled");
    if let Err(error) = schedule.finished(wake, outcome).await {
        tracing::warn!(%error, %wake, "a wake's end was not kept");
    }
}

/// How a command run ended, as its `routine_run.result` says it: `exit`
/// with the code, `timeout` when the runner stopped it at the timeout,
/// `stopped` when a caller stopped it by hand through the same kill, or
/// `error` when the command could not start (`output` says why). A run the
/// gateway stopped is also `stopped`, written at startup for rows nobody ran.
struct CommandRun {
    result: &'static str,
    exit_code: Option<i32>,
    output: String,
}

impl CommandRun {
    /// A failed run, the rule (`failed`): a non-zero exit,
    /// a timeout, or a command that could not start.
    fn failed(&self) -> bool {
        self.result == "timeout"
            || self.result == "error"
            || (self.result == "exit" && self.exit_code != Some(0))
    }
}

/// Run `command` in the bot's shell — `bash -c`, then `sh -c` where there is
/// no bash, as the toolserver runs one — until it ends or its timeout
/// comes, whichever is first. The timeout is the routine's `timeout_ms`,
/// or [`DEFAULT_TIMEOUT_MS`] when that is 0: a run is always bounded, and
/// bounded in what it keeps: stdout and stderr as they come into a tail of
/// the last [`OUTPUT_LINES`] lines / [`OUTPUT_CHARS`] characters (the
/// `OutputTail`), never a log store. `TSUKUYOMI_FROM` (and its second name,
/// `POTS_FROM`, which scripts written for the legacy gateway read) names the routine
/// in the command's environment, so a wake the command itself sets comes
/// from it.
async fn run_command(
    command: &str,
    routine_name: &str,
    timeout_ms: i64,
    stop: Arc<StopSignal>,
) -> CommandRun {
    // A stop that landed before the spawn: the command never starts, and
    // the run settles `stopped` like one ended mid-flight.
    if stop.is_stopped() {
        return CommandRun {
            result: "stopped",
            exit_code: None,
            output: String::new(),
        };
    }
    let limit = Duration::from_millis(if timeout_ms > 0 {
        timeout_ms as u64
    } else {
        DEFAULT_TIMEOUT_MS as u64
    });
    let spawn = |program: &str| {
        let mut child = Command::new(program);
        child
            .arg("-c")
            .arg(command)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("TSUKUYOMI_FROM", routine_name)
            .env("POTS_FROM", routine_name)
            .kill_on_drop(true);
        #[cfg(unix)]
        child.process_group(0);
        child.spawn()
    };
    let mut child = match spawn("bash") {
        Ok(child) => child,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => match spawn("sh") {
            Ok(child) => child,
            Err(error) => {
                return CommandRun {
                    result: "error",
                    exit_code: None,
                    output: error.to_string(),
                };
            }
        },
        Err(error) => {
            return CommandRun {
                result: "error",
                exit_code: None,
                output: error.to_string(),
            };
        }
    };
    let tail = Arc::new(Mutex::new(String::new()));
    let mut readers = Vec::new();
    let pipes: [Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>; 2] = [
        child
            .stdout
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
        child
            .stderr
            .take()
            .map(|pipe| Box::new(pipe) as Box<dyn tokio::io::AsyncRead + Unpin + Send>),
    ];
    for pipe in pipes {
        let Some(mut pipe) = pipe else { continue };
        let tail = Arc::clone(&tail);
        readers.push(tokio::spawn(async move {
            let mut buffer = [0_u8; 4096];
            loop {
                match pipe.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(read) => {
                        let text = String::from_utf8_lossy(&buffer[..read]);
                        let mut kept = tail.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                        kept.push_str(&text);
                        // Enough for the last lines, without keeping all of
                        // a command that writes a lot (the `OutputTail`).
                        if kept.len() > 16 * OUTPUT_CHARS {
                            let excess = kept.len() - 4 * OUTPUT_CHARS;
                            kept.drain(..excess);
                        }
                    }
                }
            }
        }));
    }
    let pid = child.id();
    // Whichever comes first ends the wait: the command itself, its
    // timeout, or a hand stop through `stop`. Interest in the signal is
    // registered (`enable`) before the flag is rechecked, so a stop
    // landing between the check and the select cannot be missed.
    enum Waited {
        Done(std::io::Result<std::process::ExitStatus>),
        Timeout,
        Stopped,
    }
    let notified = stop.notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    let waited = if stop.is_stopped() {
        Waited::Stopped
    } else {
        tokio::select! {
            done = child.wait() => Waited::Done(done),
            _ = tokio::time::sleep(limit) => Waited::Timeout,
            _ = &mut notified => Waited::Stopped,
        }
    };
    let run = match waited {
        Waited::Done(Ok(status)) => CommandRun {
            result: "exit",
            exit_code: status.code(),
            output: String::new(),
        },
        Waited::Done(Err(error)) => CommandRun {
            result: "error",
            exit_code: None,
            output: error.to_string(),
        },
        // Its timeout came, or a hand stopped it: stop it and what it
        // started (its process group, best effort), give it [`HALT`] to
        // die, and settle as `timeout`/`stopped` whatever happens next —
        // the halt, then the finish. One kill path for both, so a hand stop
        // ends exactly what a timeout ends.
        Waited::Timeout => {
            kill_group(&mut child, pid).await;
            CommandRun {
                result: "timeout",
                exit_code: None,
                output: String::new(),
            }
        }
        Waited::Stopped => {
            kill_group(&mut child, pid).await;
            CommandRun {
                result: "stopped",
                exit_code: None,
                output: String::new(),
            }
        }
    };
    // The pipes close when the command ends; a grandchild holding one open
    // must not hold the run's end with it.
    let _ = tokio::time::timeout(Duration::from_secs(1), futures::future::join_all(readers)).await;
    let output = tail
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    CommandRun {
        output: last_lines(&output),
        ..run
    }
}

/// Stop a command and what it started: its process group first (the
/// command runs as its own group leader, `process_group(0)` at spawn, so
/// what bash started is in it), then the child itself, then [`HALT`] for
/// it to die. Best effort throughout: settling the run does not wait on a
/// grandchild that ignores the kill.
async fn kill_group(child: &mut tokio::process::Child, pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        if let Ok(mut kill) = Command::new("kill")
            .args(["-KILL", &format!("-{pid}")])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            let _ = kill.wait().await;
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
    let _ = child.kill().await;
    let _ = tokio::time::timeout(HALT, child.wait()).await;
}

/// The last [`OUTPUT_LINES`] lines of a text, at most [`OUTPUT_CHARS`]
/// characters — the `lastLines` rule: a run's output is kept as that tail.
fn last_lines(text: &str) -> String {
    let lines = text.replace("\r\n", "\n");
    let lines = lines.trim_end();
    let tail = lines
        .split('\n')
        .rev()
        .take(OUTPUT_LINES)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");
    // Character count (characters, not UTF-16 units): keep the
    // end, which is where the reason is.
    let count = tail.chars().count();
    if count > OUTPUT_CHARS {
        tail.chars().skip(count - OUTPUT_CHARS).collect()
    } else {
        tail
    }
}

/// What a command firing's wake says: how it ended, and the last lines of
/// what it printed, indented so they cannot look like the wake's own
/// lines. A failure wake is the first of its streak (the caller only asks
/// for one then), and says so.
fn command_wake(
    name: &str,
    command: &str,
    timeout_ms: i64,
    run: &CommandRun,
    failed: bool,
) -> String {
    let how = match (run.result, run.exit_code) {
        ("exit", Some(code)) => format!("exit code {code}"),
        ("timeout", _) => {
            let limit = if timeout_ms > 0 {
                timeout_ms
            } else {
                DEFAULT_TIMEOUT_MS
            };
            format!("it ran past its timeout of {limit}ms, so it was stopped")
        }
        ("stopped", _) => "it was stopped by hand".to_string(),
        ("error", _) => format!(
            "it could not start: {}",
            run.output.lines().next().unwrap_or_default()
        ),
        _ => run.result.to_string(),
    };
    let headline = if failed {
        format!("routine {name} failed: {how}")
    } else {
        format!("routine {name} ran `{command}`: {how}")
    };
    let mut lines = vec![headline, format!("Command: {command}")];
    if !run.output.is_empty() {
        lines.push("Output:".to_string());
        lines.extend(run.output.lines().map(|line| format!("  {line}")));
    }
    if failed {
        lines.push(
            "Later failures of this routine do not wake you until one of its runs succeeds."
                .to_string(),
        );
    }
    lines.join("\n")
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
            brief: None,
            command: None,
            kind: Some("note".to_string()),
            profile: None,
            enabled: true,
            timeout_ms: 0,
            every_ms,
            next_at: Some(at("2026-12-11T09:00:00Z")),
            failing: false,
            cron: cron.map(str::to_string),
            tz: tz.map(str::to_string),
        }
    }

    #[test]
    fn a_routines_profile_resolves_or_falls_back_to_the_default_model() {
        // A bad profile string must never skip a firing: it runs on the
        // bot's default model, and records no profile it did not use.
        let models: BTreeMap<String, String> =
            BTreeMap::from([("coder".to_string(), "bifrost/c/d".to_string())]);
        assert_eq!(
            routine_task_model("nightly", Some("coder"), &models, "bifrost/a/b"),
            (Some("coder".to_string()), "bifrost/c/d".to_string())
        );
        assert_eq!(
            routine_task_model("nightly", Some("ghost"), &models, "bifrost/a/b"),
            (None, "bifrost/a/b".to_string())
        );
        assert_eq!(
            routine_task_model("nightly", None, &models, "bifrost/a/b"),
            (None, "bifrost/a/b".to_string())
        );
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

        fn posts_progress(&self) -> bool {
            true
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

    /// Policy (kaguya, 2026-12-14): only a root-context turn posts its
    /// progress to its own channel. A spawned task's mid-work narration
    /// must not appear in the main channel it forked from — its result
    /// reaches the parent via the settled-row wake instead. (This
    /// inverts the earlier strip-to-root behaviour, which put every
    /// task step in that channel as separate bot messages.)
    #[tokio::test]
    async fn progress_is_said_only_for_a_root_context_turn() {
        use crate::channels::ProgressPoster as _;

        let echo = Arc::new(Echo {
            said: Mutex::new(Vec::new()),
        });
        let platforms: Vec<Arc<dyn Platform>> = vec![Arc::clone(&echo) as Arc<dyn Platform>];
        let poster = Poster::new(&platforms);
        let root_place = "discord:#123";
        let task_place = "discord:#123/01M9T3DAZ8T5K6Z3E67D8V0H55";
        let nested_place = format!("{task_place}/01M9T3DAZ8T5K6Z3E67D8V0H55");
        assert!(poster.wants(root_place), "a root-context turn is wanted");
        assert!(
            !poster.wants(task_place),
            "a spawned task's sub-context is not wanted"
        );
        assert!(
            !poster.wants(&nested_place),
            "a deeper sub-context is not wanted either"
        );
        poster.progress(root_place, "root step").await;
        assert_eq!(
            echo.said.lock().unwrap().clone(),
            [("#123".to_string(), "root step".to_string())],
            "a root turn's progress is posted at its own place"
        );
        // Defensive: even called directly, a sub-context posts and
        // records nothing — the drop is before `post`, whose `Sending`
        // record-before-send is never reached.
        poster.progress(task_place, "task narration").await;
        poster.progress(&nested_place, "nested narration").await;
        assert_eq!(
            echo.said.lock().unwrap().clone(),
            [("#123".to_string(), "root step".to_string())],
            "no sub-context progress was posted"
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

    #[tokio::test]
    async fn a_command_runs_and_its_output_is_kept_to_the_last_lines() {
        let run = run_command(
            "printf 'one\\ntwo\\n'",
            "test",
            10_000,
            Arc::new(StopSignal::new()),
        )
        .await;
        assert_eq!(run.result, "exit");
        assert_eq!(run.exit_code, Some(0));
        assert!(!run.failed());
        assert_eq!(run.output, "one\ntwo");
        // A non-zero exit is a failure, with what it printed.
        let run = run_command(
            "echo oops; exit 3",
            "test",
            10_000,
            Arc::new(StopSignal::new()),
        )
        .await;
        assert_eq!(run.exit_code, Some(3));
        assert!(run.failed());
        assert_eq!(run.output, "oops");
        // stderr is kept with stdout, as it came.
        let run = run_command(
            "echo out; echo err >&2",
            "test",
            10_000,
            Arc::new(StopSignal::new()),
        )
        .await;
        assert!(run.output.contains("err"), "{}", run.output);
        // The tail is bounded: twenty lines, four thousand characters.
        let many = (0..100)
            .map(|line| line.to_string())
            .collect::<Vec<_>>()
            .join("\n");
        let kept = last_lines(&many);
        assert_eq!(kept.lines().count(), OUTPUT_LINES);
        assert!(kept.ends_with("99"), "{kept}");
        let long = last_lines(&"x".repeat(10_000));
        assert_eq!(long.chars().count(), OUTPUT_CHARS);
    }

    #[tokio::test]
    async fn a_command_past_its_timeout_is_stopped_and_settles_as_timeout() {
        let started = std::time::Instant::now();
        let run = run_command("sleep 30", "test", 200, Arc::new(StopSignal::new())).await;
        assert_eq!(run.result, "timeout");
        assert!(run.failed());
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the timeout stops the command rather than waiting it out: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_command_stopped_by_hand_is_killed_and_settles_as_stopped() {
        // The seam `job_stop` relies on: a hand stop ends the command
        // (process group, as its timeout does) and settles `stopped` —
        // never a mark on a process still running.
        let signal = Arc::new(StopSignal::new());
        let stopper = Arc::clone(&signal);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            stopper.request();
        });
        let started = std::time::Instant::now();
        let run = run_command("sleep 30", "test", 60_000, signal).await;
        assert_eq!(run.result, "stopped");
        assert!(!run.failed(), "a hand stop is not a failure streak");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the stop ends the command rather than waiting it out: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_routine_with_no_repeat_fires_once_and_stops() {
        // The one-shot shape a `timeout`/`after` routine is armed in: no
        // interval and no cron, so after its one firing there is no next.
        let now = at("2026-12-11T09:00:00Z");
        assert_eq!(routine_next(&routine(None, None, None), now), None);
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
