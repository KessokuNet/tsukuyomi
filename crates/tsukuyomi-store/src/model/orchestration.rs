//! What makes the agent run, as types: wakes, children, timers and routines.
//!
//! Mirrors `schema/migrations/0003_orchestration.surql`.

use surrealdb::types::{Datetime, Object, RecordId, SurrealValue};

/// `wake` — one reason to run a turn, queued. The queue is `state = pending`, ordered by `at`.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Wake {
    pub id: Option<RecordId>,
    pub conversation: RecordId,
    pub reason: WakeReason,
    /// The thing that caused it: the entry, the timer that came due, the child that ended.
    pub trigger: Option<RecordId>,
    pub place: Option<RecordId>,
    pub person: Option<RecordId>,
    /// The wake message, exactly as the agent was given it.
    pub text: String,
    /// The platform's own event payload, for debugging a wake that made no sense.
    pub raw: Option<Object>,
    pub state: WakeState,
    /// The run this wake started, when it started one.
    pub run: Option<RecordId>,
    pub at: Datetime,
    pub finished_at: Option<Datetime>,
}

impl Wake {
    pub const TABLE: &'static str = "wake";
}

/// `wake.reason`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum WakeReason {
    Mention,
    Dm,
    Message,
    Relevant,
    Steer,
    Interaction,
    Timer,
    Child,
    Bus,
    Start,
}

/// `wake.state`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum WakeState {
    Pending,
    Running,
    Done,
    Skipped,
    Failed,
}

/// `child` — a background worker: brief in, conversation and answer out.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Child {
    pub id: Option<RecordId>,
    /// The child's own conversation; unique, because a child is one conversation.
    pub conversation: RecordId,
    pub brief: String,
    pub profile: Option<String>,
    pub model: String,
    pub provider: String,
    pub state: ChildState,
    /// How it ended; `None` while it has not.
    pub outcome: Option<ChildOutcome>,
    /// Its final answer, verbatim: what the parent is woken with.
    pub result: Option<String>,
    pub error: Option<String>,
    pub started_at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl Child {
    pub const TABLE: &'static str = "child";
}

/// `child.state`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum ChildState {
    Starting,
    Working,
    Waiting,
    Done,
    Failed,
    Stopped,
}

/// `child.outcome`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum ChildOutcome {
    Answered,
    Failed,
    Stopped,
    Timeout,
}

/// `spawned` — a conversation started a child. An edge table, so `in` and `out`.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Spawned {
    pub id: Option<RecordId>,
    /// The parent conversation.
    pub r#in: RecordId,
    /// The child.
    pub r#out: RecordId,
    pub at: Datetime,
}

impl Spawned {
    pub const TABLE: &'static str = "spawned";
}

/// `routine` — a scheduled job: a command, a wake with a note, or a child.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Routine {
    pub id: Option<RecordId>,
    /// The routine's name; unique.
    pub name: String,
    pub every_ms: Option<i64>,
    pub cron: Option<String>,
    /// The IANA zone a cron routine fires by wall clock in (0015); `None`
    /// is this machine's zone, resolved when the next firing is computed.
    pub tz: Option<String>,
    /// The wake text, for a routine that wakes the agent.
    pub note: Option<String>,
    /// The brief a child routine starts its child with (0021).
    pub brief: Option<String>,
    /// note, run or child: which payload this routine carries (0027).
    pub kind: Option<String>,
    /// The `[profiles.<name>]` a firing that starts model work runs on
    /// (0028); `None` is the bot's default profile. Applied where the
    /// firing starts a task; a note/command firing starts no model run.
    pub profile: Option<String>,
    /// Whether the scheduler fires it; false holds it without deleting it (0027).
    pub enabled: bool,
    /// Where it wakes: the conversation key (an address such as `discord:#123`).
    pub place: Option<String>,
    /// The program or script to run, for a routine that runs one.
    pub command: Option<String>,
    /// How long a run may take; 0 means no limit.
    pub timeout_ms: i64,
    pub next_at: Option<Datetime>,
    /// True while the last run failed: the next failure is not reported again until one
    /// succeeds.
    pub failing: bool,
    pub created_at: Datetime,
}

impl Routine {
    pub const TABLE: &'static str = "routine";
}

/// `routine_run` — one firing of a routine.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct RoutineRun {
    pub id: Option<RecordId>,
    pub routine: RecordId,
    pub result: RoutineRunResult,
    pub exit_code: Option<i64>,
    /// The last lines the command printed: enough to see why it failed.
    pub output: Option<String>,
    /// The child this firing started, when it started one.
    pub child: Option<RecordId>,
    /// The wake this firing set, when it set one.
    pub wake: Option<RecordId>,
    pub started_at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl RoutineRun {
    pub const TABLE: &'static str = "routine_run";
}

/// `routine_run.result`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum RoutineRunResult {
    Running,
    Exit,
    Timeout,
    Error,
    Stopped,
    Woke,
    Child,
}

/// `timer` — a wake at a time.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Timer {
    pub id: Option<RecordId>,
    pub conversation: RecordId,
    pub due_at: Datetime,
    /// What to wake with; `None` for a timer that only runs a routine.
    pub note: Option<String>,
    pub state: TimerState,
    pub set_by: TimerSetBy,
    pub source: Option<String>,
    /// The caller's id for this timer; unique when set, so arming twice is one timer.
    pub request_id: Option<String>,
    pub routine: Option<RecordId>,
    pub child: Option<RecordId>,
    /// The wake it produced when it fired.
    pub wake: Option<RecordId>,
    pub created_at: Datetime,
    pub fired_at: Option<Datetime>,
}

impl Timer {
    pub const TABLE: &'static str = "timer";
}

/// `timer.state`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum TimerState {
    Armed,
    Fired,
    Cancelled,
}

/// `timer.set_by`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum TimerSetBy {
    Agent,
    Person,
    Routine,
}
