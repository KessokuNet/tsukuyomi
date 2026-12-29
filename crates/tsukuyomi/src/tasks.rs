//! Tasks: the same agent, started with a brief, working while this one talks.
//!
//! A task is not a thread: it has its own conversation, its own run and its
//! own tools, and it ends by answering. The same mechanism was called a
//! *child* elsewhere; tsukuyomi says *task* throughout (2026-12-12 ruling, deliberate
//! naming deviation — the schema table keeps its 0003 name `child`).
//!
//! * **a cap** on how many run at once, shared by all of them, so a task
//!   that starts tasks cannot exhaust the machine;
//! * **a brief** — the first message, and the one that says who asked and
//!   where, because a task has no conversation to read;
//! * **a result** — its final answer: read with the `task` tool, waited
//!   for with it, and, when nobody was waiting, woken into the parent
//!   conversation as one line, because a result that arrives nowhere is
//!   lost;
//! * **a stop** that ends it and everything it started;
//! * **a revive** — an ended task run again from its brief in its own
//!   conversation ([`TaskTools::revive`]), for work that is still wanted
//!   after the task died.
//!
//! Each task is a conversation in the same store, so the machinery it uses
//! is the one the parent uses — which is why a task is cheap and why its
//! work survives a restart (the run's checkpoint, like any turn's): a task
//! left `starting`/`working` by a restart is re-driven at startup
//! ([`TaskTools::resume_working`]), its brief re-asked in its context so
//! the driver resumes the checkpointed run — never settled failed behind
//! the runner's back.
//!
//! A routine firing that names a brief starts a task instead of a wake
//! (`routine_run.child`), through [`Tasks::start_routine`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use surrealdb::types::RecordIdKey;
use tokio::sync::oneshot;
use tracing::Instrument;
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::schedule::Schedule;
use tsukuyomi_store::tasks::{Push, Task, Tasks as Store};

use crate::channels::{ContextId, Inbox, Message, Part, Reply};

/// How long a `wait` may block one tool call. Omitted `seconds` caps at
/// [`WAIT_DEFAULT`]: tasks are async by default — a task's end wakes the
/// parent conversation anyway, so waiting is the exception for a result
/// needed before speaking again, and an explicit `seconds` (up to
/// [`WAIT_CEILING`]) is how a caller asks to wait longer. A wait that
/// times out says so, and says to end the turn instead.
/// The name of the tool this module serves, as the model calls it. Surfaces
/// that cannot reach a spawned task's end withhold it by this name (the
/// OpenAI wires: a task started there would run in the background of a
/// conversation its caller is not watching).
pub const TASK_TOOL: &str = "task";

const WAIT_DEFAULT: Duration = Duration::from_secs(30);
const WAIT_CEILING: Duration = Duration::from_secs(3600);

/// The task runner and its tools, beside every tool `inner` serves.
pub struct TaskTools {
    store: Store,
    schedule: Schedule,
    /// The hub a started task's brief is handed to, and a finished task's
    /// end is woken into: set by the bot once the hub exists (the runner
    /// cannot exist before its store, and the hub cannot exist before its
    /// tools — the same knot `WakeTools` avoids by never asking).
    inbox: Mutex<Option<Arc<dyn Inbox>>>,
    inner: Arc<dyn ToolHost>,
    /// What a pushed update looks like is built here; the poster is a
    /// plain HTTP client so a test can aim it at a loopback listener. It
    /// carries a timeout (spec §4.3.3 recommends 10–30 s for webhook
    /// requests): a push is awaited on a task's transition, and an
    /// unbounded poster could stall the runner on a dead webhook.
    poster: reqwest::Client,
    /// The bucket store whose artifacts a task's conversation carried render
    /// as its returns, when wired in (see [`TaskTools::with_artifacts`]).
    /// Absent, a task's artifacts are its synthetic result text alone, as
    /// before.
    artifacts: Option<tsukuyomi_store::Artifacts>,
    /// Tasks currently running under this process, by id: what `stop`
    /// aborts. A task left working by a previous process is re-driven at
    /// startup (`resume_working`) and lands here like any other; one
    /// still not running in this process (its runner not yet resumed, or
    /// resumed by another) stops by settling its row.
    running: Arc<Mutex<HashMap<String, tokio::task::AbortHandle>>>,
    /// Steers handed to the tasks running in this process, by id: the reply
    /// slots of the messages [`steer`](TaskTools::steer) asked the hub with
    /// — the local fast path. An entry exists only while the runner loop
    /// may still accept steers for that task — created in `run`, before the
    /// runner spawns, and removed when the runner's turns end (the final
    /// drain in `next_steer_slot` takes this lock, which is what closes
    /// the end-of-task race) and in `stop_tree`. A slot that resolved was
    /// taken by a turn that has finished; a pending one is a continuation
    /// the runner awaits instead of settling. No entry here with a working
    /// row means the task is owned elsewhere (or not yet resumed here), so
    /// a steer is persisted as a `task_steer` row (0032) and the owning
    /// process's clock tick delivers it (see `clock.rs`).
    steers: Arc<tokio::sync::Mutex<HashMap<String, Vec<oneshot::Receiver<Reply>>>>>,
}

/// The root place of a conversation: every trailing `/<ulid>` segment of a
/// spawned task's context stripped off (see [`TaskTools::start`], which forms
/// `<parent>/<ulid>`), so `discord:#123/<ulid>` becomes `discord:#123`.
///
/// A task's context is shaped for the hub and the store — one task per
/// context, a nested task forking its parent's — not for a chat surface: a
/// person only ever sees the place the task forked from, so that is where
/// its progress belongs. Said at the task context verbatim, the progress
/// names an address no platform owns (`discord:#123/<ulid>` is not a
/// Discord address) and is dropped — on kaguya (2026-12-14) every step of
/// a spawned task's turn vanished until the one final bundled answer.
///
/// Only a segment that parses as a ULID strips, and never a purely numeric
/// one: a numeric segment is a platform id (a Discord snowflake in
/// `#<channel>/<thread>`) and must survive untouched, even at 26 digits,
/// where digits alone would parse as Crockford base32. A plain context and
/// a standalone `task:<ulid>` — no `/`, so the rule never fires — return
/// unchanged.
pub(crate) fn parent_place(context: &str) -> &str {
    let mut place = context;
    while let Some((parent, segment)) = place.rsplit_once('/') {
        if parent.is_empty()
            || segment.is_empty()
            || segment.bytes().all(|b| b.is_ascii_digit())
            || ulid::Ulid::from_string(segment).is_err()
        {
            break;
        }
        place = parent;
    }
    place
}

impl TaskTools {
    /// The task tools over `store`, beside `inner`.
    pub fn new(store: Store, schedule: Schedule, inner: Arc<dyn ToolHost>) -> Self {
        Self {
            store,
            schedule,
            inbox: Mutex::new(None),
            inner,
            artifacts: None,
            poster: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            running: Arc::new(Mutex::new(HashMap::new())),
            steers: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }

    /// The hub started tasks run on and ended tasks wake into.
    pub fn with_inbox(self, inbox: Arc<dyn Inbox>) -> Self {
        self.set_inbox(inbox);
        self
    }

    /// Hand the runner its hub after assembly (the bot builds tools before
    /// the hub exists; see `bot.rs`).
    pub fn set_inbox(&self, inbox: Arc<dyn Inbox>) {
        *self.inbox.lock().unwrap() = Some(inbox);
    }

    /// Render bucket artifacts on this runner's returns: `tasks/get`,
    /// `tasks/list`, subscribe and the push events include the artifacts
    /// `task`'s conversation carried (see [`TaskTools::bucket_artifacts`]).
    pub fn with_artifacts(mut self, artifacts: tsukuyomi_store::Artifacts) -> Self {
        self.artifacts = Some(artifacts);
        self
    }

    /// The names this host answers itself.
    const NAMES: [&str; 1] = [TASK_TOOL];

    /// The `task` tool, as the model sees it.
    fn definition(&self) -> ToolDef {
        ToolDef::new(
            "task",
            "Tasks: agents that work in the background, so you stay free to talk. \
             action start: a new task with a short title and a brief (place: the address \
             of the place it works for, by default the place you work on; \
             profile and model: optional, defaulting to yours). It starts with an \
             empty conversation and the brief, has this tool too, and runs \
             asynchronously: start returns at once and the task works in the \
             background with longer timeouts than this conversation's. \
             list: your tasks. result: a task's last final message (task: its ID); \
             a running task's progress reads with read_context at its context. \
             wait: blocks until the tasks listed in tasks have ended (any: true for any \
             one of them), then gives each one's end and final message — capped \
             at 30s unless seconds says longer (max 3600), and while you wait \
             this conversation can do nothing else. Async is the default: \
             start the task, say what you delegated, and end your turn; its \
             end wakes this conversation. Wait only when you cannot speak \
             again without the result. \
             stop: stops a task and everything it started. \
             steer: sends a message to a running task (message: what to say); it \
             reads it at its next step boundary and keeps working on the same \
             conversation and work, instead of stopping it and starting fresh — \
             only a running task can be steered, whichever process started it. \
             revive: runs an ended task again (task: its ID) — a finished, \
             failed or stopped task can be revived with its id, never a running \
             one. It runs again in its own conversation from its brief, resuming \
             its checkpointed work, and its end settles and wakes its parent \
             again; this is the path when a task died — including one settled \
             failed by an earlier restart — and its work is still wanted, \
             instead of starting a similar task from scratch. \
             A task's end wakes its parent conversation with one line naming it. \
             All tasks share the cap. A task is model work with a brief; a long \
             shell command (a build, a test suite) is `background`, not a task.",
            json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["start", "list", "result", "wait", "stop", "steer", "revive"] },
                    "title": { "type": "string" },
                    "brief": { "type": "string" },
                    "place": { "type": "string" },
                    "profile": { "type": "string" },
                    "model": { "type": "string" },
                    "task": { "type": "string" },
                    "message": { "type": "string" },
                    "tasks": { "type": "array", "items": { "type": "string" } },
                    "any": { "type": "boolean" },
                    "seconds": { "type": "number" }
                },
                "required": ["action"]
            }),
        )
    }

    fn inbox(&self) -> Result<Arc<dyn Inbox>> {
        self.inbox
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::Tool("tasks cannot run yet: no hub is wired".into()))
    }

    /// Start a task for `parent` (a conversation key) with `brief`, and run
    /// it to its end in the background. Answers the task row.
    ///
    /// The task's conversation is `<parent>/<ulid>` when it forked from a
    /// parent (the native fork shape), else a fresh `task:<ulid>` key.
    pub async fn start(
        &self,
        parent: Option<&str>,
        brief: &str,
        profile: Option<&str>,
        model: &str,
    ) -> Result<Task> {
        let context = match parent {
            Some(parent) => format!("{parent}/{}", crate::id()),
            None => format!("task:{}", crate::id()),
        };
        let task = self
            .store
            .start(&context, parent, brief, profile, model)
            .await?;
        let task_span = Self::task_span(&task);
        tracing::event!(name: "task.started", target: crate::tracing::TRACE_TARGET, parent: &task_span, tracing::Level::DEBUG, task.id = task.id.as_str(), error = "");
        self.run(task.id.clone(), context, brief.to_string(), task_span)
            .await;
        Ok(task)
    }

    /// One `task` episode for a task row: the span the run is instrumented
    /// with, closed when the run settles. Both a freshly started task and
    /// one resumed after a restart open theirs here, with the same fields.
    fn task_span(task: &Task) -> tracing::Span {
        let task_span = tracing::debug_span!(
            target: crate::tracing::TRACE_TARGET,
            "task",
            trace.episode = true,
            trace.conversation = task.context.as_str(),
            task.id = task.id.as_str(),
            task.context = task.context.as_str(),
            task.model = task.model.as_str(),
            task.parent = tracing::field::Empty,
            task.profile = tracing::field::Empty,
            error = tracing::field::Empty
        );
        if let Some(parent) = &task.parent {
            task_span.record("task.parent", parent.as_str());
        }
        if let Some(profile) = &task.profile {
            task_span.record("task.profile", profile.as_str());
        }
        task_span
    }

    /// Re-drive every task a previous process left `starting` or
    /// `working`, through the same `run` path a fresh start takes — so the
    /// settle, the push transitions and the wake of the parent all apply,
    /// and the turn in the task's context resumes its checkpointed run
    /// rather than starting over from the brief alone.
    ///
    /// Deliberately not through `start`: no new row and no cap check —
    /// these rows were already counted against the cap when they were
    /// started. A store read that fails warns and answers 0; the rows
    /// stay `working`, exactly as an unreadable startup left them before
    /// resuming existed. Answers how many were resumed.
    pub async fn resume_working(&self) -> usize {
        let working = match self.store.working().await {
            Ok(working) => working,
            Err(error) => {
                tracing::warn!(%error, "the tasks left working by a previous run could not be read; they stay working");
                return 0;
            }
        };
        let resumed = working.len();
        for task in &working {
            tracing::info!(task = %task.id, context = %task.context, "resuming a task left working by a previous run");
            let task_span = Self::task_span(task);
            self.run(
                task.id.clone(),
                task.context.clone(),
                task.brief.clone(),
                task_span,
            )
            .await;
        }
        if resumed > 0 {
            tracing::info!(resumed, "tasks left working by a previous run were resumed");
        }
        resumed
    }

    /// Run an ended task again, in its own conversation from its brief:
    /// the row is reset to `starting` with its end cleared (the store's
    /// guarded `revive`), then re-run through the same `run` path a fresh
    /// start and a restart-resume take — so the brief re-ask resumes the
    /// checkpointed run, and the settle, the push transitions and the
    /// wake of the parent all apply exactly as for a fresh start.
    /// Refused while the task has not ended, naming its state: a running
    /// task is steered or stopped, never double-run. Deliberately not
    /// through `start`: no new row and no cap check — the row was already
    /// counted against the cap when it was first started, as with
    /// `resume_working`.
    pub async fn revive(&self, id: &str) -> Result<Task> {
        let task = self
            .store
            .task(id)
            .await?
            .ok_or_else(|| Error::Tool(format!("no task `{id}`")))?;
        if !matches!(task.state.as_str(), "done" | "failed" | "stopped") {
            return Err(Error::Tool(format!(
                "task {} is {}, not ended: only a done, failed or stopped task can be revived",
                task.id, task.state
            )));
        }
        let revived = self.store.revive(&task.id).await?;
        let task_span = Self::task_span(&revived);
        self.run(
            revived.id.clone(),
            revived.context.clone(),
            revived.brief.clone(),
            task_span,
        )
        .await;
        Ok(revived)
    }

    /// Start the task a routine firing began, naming it in `routine_run`:
    /// the routine's brief is the task's brief, in a fresh context.
    /// `profile`/`model` are the routine's resolved profile (0027) —
    /// `None`/the bot default when it named none, or named one that did
    /// not resolve — recorded on the task row as every task records the
    /// profile and model it was started with.
    pub async fn start_routine(
        &self,
        routine_id: &str,
        place: &str,
        brief: &str,
        profile: Option<&str>,
        model: &str,
    ) -> Result<Task> {
        let task = self.start(Some(place), brief, profile, model).await?;
        // Name the task in the firing that started it, so "why does this
        // task exist" is answerable from the routine side too.
        if let Err(error) = self.store.link_routine(routine_id, &task.id).await {
            tracing::warn!(%error, routine = routine_id, task = task.id, "a routine's task was not named in its firing");
        }
        Ok(task)
    }

    /// Run one started task to its end: ask the hub in its own context,
    /// settle its row, push its transitions, and wake its parent when
    /// nobody was waiting.
    ///
    /// Async only for the steers entry: it is created here, before the
    /// runner spawns (the entry lives under a tokio mutex, whose lock is
    /// an await), so a runner that finishes at once removes it at its end
    /// instead of leaving an entry created for a settled task behind —
    /// and a steer sent the moment `start` returns already finds it.
    async fn run(&self, id: String, context: String, brief: String, span: tracing::Span) {
        self.steers.lock().await.insert(id.clone(), Vec::new());
        let me = self.clone_shallow();
        let key = id.clone();
        let record = span.clone();
        let handle = tokio::spawn(
            async move { me.run_task(id, context, brief, record).await }.instrument(span),
        );
        self.running
            .lock()
            .unwrap()
            .insert(key, handle.abort_handle());
    }

    async fn run_task(&self, id: String, context: String, brief: String, task_span: tracing::Span) {
        let result = async {
            let inbox = self.inbox()?;
            self.store.mark_working(&id).await?;
            self.push(&id).await;
            let from = format!("restart: the task {id} was started with this brief");
            let arrival = Message::say(format!("[brief from {from}]\n{brief}"));
            let mut slot = inbox
                .ask(ContextId::from(context.clone()), arrival)
                .await
                .map_err(|error| Error::Tool(error.to_string()))?;
            // One turn, then any steer its turn did not take as a
            // continuation: a steer the running turn read mid-way resolves
            // its slot with that turn's answer and is dropped by the drain;
            // a pending one is awaited as the next turn instead of settling
            // over it. `last` is the last real answer, kept so a
            // continuation that disconnects settles with it rather than
            // failing a task that had already answered.
            let mut last: Option<String> = None;
            loop {
                let text = match slot.await {
                    Err(_) => match last {
                        Some(text) => break Ok(text),
                        None => {
                            break Err(Error::Tool(
                                "the task's turn ended without answering".into(),
                            ));
                        }
                    },
                    Ok(Err(reason)) => break Err(Error::Tool(reason.to_string())),
                    Ok(Ok(answer)) => answer.text.clone(),
                };
                match self.next_steer_slot(&id).await {
                    Some(next) => {
                        last = Some(text);
                        slot = next;
                    }
                    None => break Ok(text),
                }
            }
        }
        .await;
        // No steer may register past the last turn: the entry goes before
        // the row settles, so a steer racing the settle finds no entry and
        // is refused rather than enqueued into a finished task's
        // conversation. (A successful drain already removed it; an error
        // path, which never drains, is closed here.)
        self.steers.lock().await.remove(&id);
        let settled = match result {
            Ok(text) => self.store.finish_answered(&id, &text).await,
            Err(error) => self.store.finish_failed(&id, &error.to_string()).await,
        };
        match settled {
            Ok(task) => {
                self.push(&task.id).await;
                let woke_parent = self.wake_parent(&task).await;
                if task.parent.is_some() {
                    tracing::event!(name: "task.woke_parent", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, task.id = task.id.as_str(), task.woke_parent = woke_parent, error = if woke_parent { "" } else { "a task's end could not wake its parent" });
                }
                if let Some(why) = &task.error {
                    task_span.record("error", why.as_str());
                }
                tracing::event!(name: "task.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, task.id = task.id.as_str(), task.outcome = task.outcome.as_deref().unwrap_or_default(), task.error = task.error.as_deref().unwrap_or_default(), error = task.error.as_deref().unwrap_or_default());
            }
            Err(error) => {
                tracing::warn!(%error, task = id, "a task's end was not kept");
                let why = error.to_string();
                tracing::event!(name: "task.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, task.id = id.as_str(), task.outcome = "settle_failed", error = why.as_str());
                task_span.record("error", why.as_str());
            }
        }
        self.running.lock().unwrap().remove(&id);
    }

    /// The next pending steer's slot, when a finished turn left one: the
    /// drain the runner takes between turns. The entry is removed under
    /// the steers lock and reinserted with its remaining pending slots in
    /// the same lock acquisition, so a steer registering concurrently
    /// either lands before the partition (and is handled: taken by the
    /// turn, or pending here) or after it (finding the reinserted entry,
    /// or no entry at all once the runner is done) — never in a gap
    /// between the two. No pending steer removes the entry for good:
    /// that removal is the synchronization that closes the end-of-task
    /// race with [`steer`](TaskTools::steer).
    async fn next_steer_slot(&self, id: &str) -> Option<oneshot::Receiver<Reply>> {
        let mut steers = self.steers.lock().await;
        let receivers = steers.remove(id)?;
        let (_resolved, mut pending) = partition_steers(receivers);
        let next = (!pending.is_empty()).then(|| pending.remove(0));
        if next.is_some() {
            steers.insert(id.to_string(), pending);
        }
        next
    }

    /// One line into the parent conversation when a task ends — the end
    /// the parent is told. A `wait` reads the row itself, so this wake is
    /// for the unattended case; a parent that both waited and is woken
    /// reads one extra line naming an end it already saw, which is noise
    /// it can ignore, never a lost result. (Tracking live waiters to
    /// suppress it is a refinement, not a correctness need.)
    async fn wake_parent(&self, task: &Task) -> bool {
        let Some(parent) = task.parent.as_deref() else {
            return true;
        };
        let line = match task.outcome.as_deref() {
            Some("answered") => {
                let first = task
                    .result
                    .as_deref()
                    .unwrap_or_default()
                    .lines()
                    .find(|line| !line.trim().is_empty())
                    .unwrap_or("(no text)");
                format!("task {} finished: {}", task.id, first)
            }
            Some("failed") => format!(
                "task {} could not answer: {}",
                task.id,
                task.error.as_deref().unwrap_or("unknown")
            ),
            _ => format!("task {} ended ({:?})", task.id, task.outcome),
        };
        let wake = self
            .schedule
            .wake(parent, &line, "child", Some(&task.id))
            .await;
        if let Err(error) = &wake {
            tracing::warn!(%error, task = task.id, "a task's end could not wake its parent");
        }
        wake.is_ok()
    }

    /// POST a task's transition to every webhook registered for it.
    /// Best-effort and loud: a push that fails is one warning, never a
    /// failed end (the row is the record; the push is a doorbell).
    ///
    /// The payload is a spec `StreamResponse` (§3.1.7, §4.3.3) — a
    /// `statusUpdate`, preceded by an `artifactUpdate` when the task
    /// answered — POSTed as `application/a2a+json`, with the
    /// registration's `AuthenticationInfo` (or its legacy bearer token)
    /// as the `Authorization` header.
    async fn push(&self, task_id: &str) {
        let pushes = match self.store.pushes(task_id).await {
            Ok(pushes) => pushes,
            Err(error) => {
                tracing::warn!(%error, task = task_id, "a task's push registrations could not be read");
                return;
            }
        };
        let Some(task) = self.store.task(task_id).await.ok().flatten() else {
            return;
        };
        let bucket = self.bucket_artifacts(&task).await;
        let events = push_events(&task, bucket);
        for push in &pushes {
            let authorization = push_authorization(push);
            if let Some(authorization) = &authorization
                && reqwest::header::HeaderValue::from_str(authorization).is_err()
            {
                tracing::warn!(
                    task = task_id,
                    url = push.url,
                    "a task push's credentials are not a valid authorization header; not delivered"
                );
                continue;
            }
            for event in &events {
                let body = match serde_json::to_string(event) {
                    Ok(body) => body,
                    Err(error) => {
                        tracing::warn!(%error, task = task_id, "a task push could not be rendered");
                        continue;
                    }
                };
                let mut request = self
                    .poster
                    .post(&push.url)
                    .header("content-type", "application/a2a+json")
                    .body(body);
                if let Some(authorization) = &authorization {
                    request = request.header("authorization", authorization.as_str());
                }
                match request.send().await {
                    Ok(response) if response.status().is_success() => {}
                    Ok(response) => {
                        tracing::warn!(task = task_id, url = push.url, status = %response.status(), "a task push was refused by its webhook");
                    }
                    Err(error) => {
                        tracing::warn!(%error, task = task_id, url = push.url, "a task push could not be delivered");
                    }
                }
            }
        }
    }

    /// A shallow clone sharing the running registry (the runner spawns
    /// itself): same store, schedule, inbox, poster.
    fn clone_shallow(&self) -> Self {
        Self {
            store: self.store.clone(),
            schedule: self.schedule.clone(),
            inbox: Mutex::new(self.inbox.lock().unwrap().clone()),
            inner: Arc::clone(&self.inner),
            artifacts: self.artifacts.clone(),
            poster: self.poster.clone(),
            running: Arc::clone(&self.running),
            steers: Arc::clone(&self.steers),
        }
    }

    /// The bucket artifacts `task`'s conversation carried, as A2A artifacts:
    /// every artifact a `carried` edge links from the task conversation's
    /// entries, fetched hash-verified and mapped by the wire's
    /// [`crate::wire::bucket_artifact`] (text, data and file parts within its
    /// inline cap; name and metadata without bytes past it). Empty when no
    /// store is wired, none link, or the store does not answer — rendering
    /// then falls back to the synthetic result artifact, never fails for a
    /// bucket.
    pub async fn bucket_artifacts(&self, task: &Task) -> Vec<::a2a::Artifact> {
        let Some(artifacts) = &self.artifacts else {
            return Vec::new();
        };
        let rows = match artifacts.for_conversation(&task.context).await {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, task = task.id, "a task's carried artifacts could not be read");
                return Vec::new();
            }
        };
        let mut rendered = Vec::with_capacity(rows.len());
        for row in &rows {
            let id = row.id.as_ref().map(bare_id).unwrap_or_default();
            let bytes = match artifacts.get(&id).await {
                Ok(Some(got)) => Some(got.bytes),
                Ok(None) => None,
                Err(error) => {
                    tracing::warn!(%error, task = task.id, artifact = id, "a carried artifact's bytes could not be read");
                    None
                }
            };
            rendered.push(crate::wire::bucket_artifact(row, bytes.as_deref()));
        }
        rendered
    }

    /// One task row by id (the wire's `tasks/get`).
    pub async fn task_row(&self, id: &str) -> Result<Option<Task>> {
        self.store.task(id).await
    }

    /// Every task row (the wire's `tasks/list`).
    pub async fn all_rows(&self) -> Result<Vec<Task>> {
        self.store.all().await
    }

    /// Register a push webhook for a task (the wire's push config).
    pub async fn register_push(
        &self,
        task: &str,
        url: &str,
        token: Option<&str>,
        auth_scheme: Option<&str>,
        auth_credentials: Option<&str>,
    ) -> Result<Push> {
        self.store
            .register_push(task, url, token, auth_scheme, auth_credentials)
            .await
    }

    /// A task's push registrations.
    pub async fn pushes(&self, task: &str) -> Result<Vec<Push>> {
        self.store.pushes(task).await
    }

    /// Remove one push registration.
    pub async fn remove_push(&self, id: &str) -> Result<bool> {
        self.store.remove_push(id).await
    }

    /// Stop a task and everything it started: descendants settle first
    /// (deepest first, so no new descendant appears while stopping), then
    /// the task itself. Each abort is local when it runs here; a task
    /// started elsewhere settles its row stopped — its run, resumed by
    /// no one, ends there rather than working forever.
    pub async fn stop(&self, id: &str) -> Result<Task> {
        self.stop_tree(id).await
    }

    /// Hand `message` to `task`'s live turn in this process, framed, and
    /// register its reply slot — the local delivery both entry points
    /// share: [`steer`](TaskTools::steer) when the task runs here, and
    /// [`deliver_pending_steers`](TaskTools::deliver_pending_steers) when
    /// this process owns a steer written elsewhere. Registering the slot
    /// takes the steers lock and holds it across the hub ask that enqueues
    /// the message: the turn's progress never needs that lock, so a full
    /// hub queue cannot deadlock on it, and the runner's drain blocks only
    /// until its own drain. A steer therefore either registers before the
    /// drain (and is taken or continued) or finds no entry — an internal
    /// refusal [`steer`](TaskTools::steer) turns into the durable path,
    /// never an orphan turn in the task's conversation either way.
    async fn deliver_local(&self, task: &Task, mut message: Message) -> Result<()> {
        let inbox = self.inbox()?;
        // Framed like a chat arrival the driver hands a running turn
        // (`[arrived while you worked]`): the steer marker goes first,
        // any file or data parts ride after it.
        message
            .parts
            .insert(0, Part::text("[steer while you work]"));
        if message.message_id.is_none() {
            message.message_id = Some(crate::id().to_string());
        }
        message.task_id = Some(task.id.clone());
        message.context_id = Some(ContextId::from(task.context.clone()));
        let mut steers = self.steers.lock().await;
        let entry = steers.get_mut(&task.id).ok_or_else(|| {
            Error::Tool(format!(
                "task {} is not running in this process, so no live turn can be steered here",
                task.id
            ))
        })?;
        let slot = inbox
            .ask(ContextId::from(task.context.clone()), message)
            .await
            .map_err(|error| Error::Tool(error.to_string()))?;
        entry.push(slot);
        Ok(())
    }

    /// Steer a running task: hand `message` to its live turn and answer the
    /// task's row at once — a steer never waits for the task's answer. The
    /// turn reads it at its next step boundary; what the turn does not
    /// take, the runner awaits as a continuation turn before settling
    /// (see `run_task`).
    ///
    /// The one delivery entry, for the `task` tool's steer action and the
    /// wire's `message/send` carrying a `taskId`. When the task runs in
    /// this process ([`deliver_local`](TaskTools::deliver_local)) the hub
    /// ask is the delivery, parts and all. When it does not — its runner is
    /// in another process sharing this store, or not yet resumed here —
    /// the steer lands as a durable `task_steer` row (0032) the owning
    /// process's clock delivers (`deliver_pending_steers`); cross-process
    /// steers carry text only, file/data parts degrading to their text
    /// projection. Refused, never silently continued, only when the task
    /// has ended: absence of a local entry with a working row now means
    /// "owned elsewhere (or not yet resumed)", not a refusal.
    pub async fn steer(&self, id: &str, message: Message) -> Result<Task> {
        let task = self
            .store
            .task(id)
            .await?
            .ok_or_else(|| Error::Tool(format!("no task `{id}`")))?;
        if task.ended() {
            return Err(Error::Tool(format!(
                "task {} has ended ({}): a steered message cannot reach it; start a new task",
                task.id, task.state
            )));
        }
        // Captured before the message may move into the local path: the
        // durable row carries exactly this text.
        let text = message.text();
        let local = self.inbox().is_ok() && self.steers.lock().await.contains_key(&task.id);
        if local {
            // Peeked, then delivered: deliver_local re-takes the locks
            // itself, so the entry may vanish between the peek and the
            // delivery (the runner's final drain). That rare race falls
            // through to the durable path below, with the pre-captured
            // text, rather than refusing a task that is still working.
            match self.deliver_local(&task, message).await {
                Ok(()) => return Ok(task),
                Err(error) if error.to_string().contains("not running in this process") => {}
                Err(error) => return Err(error),
            }
        }
        self.store.steer(&task.id, &text).await?;
        Ok(task)
    }

    /// Deliver the pending cross-process steers this process owns, claimed
    /// one by one so exactly one owner delivers each. Called on the
    /// clock's tick (`clock.rs`); answers how many were delivered. A read
    /// of the pending rows that itself fails propagates — the caller logs
    /// it and the next tick retries — while one bad row never blocks the
    /// rest of the batch.
    pub async fn deliver_pending_steers(&self) -> Result<usize> {
        let pending = self.store.pending_steers(32).await?;
        let mut delivered = 0usize;
        for steer in &pending {
            if !self.steers.lock().await.contains_key(&steer.task) {
                // Not running here: another process owns it and leaves it
                // pending — unless the task is gone or ended, in which case
                // no owner will ever take it and it is dropped here.
                match self.store.task(&steer.task).await {
                    Ok(None) => {
                        let _ = self.store.drop_steer(&steer.id).await;
                    }
                    Ok(Some(task)) if task.ended() => {
                        let _ = self.store.drop_steer(&steer.id).await;
                    }
                    _ => {}
                }
                continue;
            }
            // Running here: claim it across processes first; losing the
            // race means another owner took it, and it is not ours to read.
            match self.store.claim_steer(&steer.id).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    tracing::warn!(%error, task = %steer.task, steer = %steer.id, "a pending task steer could not be claimed");
                    continue;
                }
            }
            let task = match self.store.task(&steer.task).await {
                Ok(Some(task)) if !task.ended() => task,
                _ => {
                    let _ = self.store.drop_steer(&steer.id).await;
                    continue;
                }
            };
            match self
                .deliver_local(&task, Message::say(steer.text.clone()))
                .await
            {
                Ok(()) => delivered += 1,
                Err(error) => {
                    // Claimed but not handed over: the runner drained its
                    // entry between the peek and the ask, or the hub refused.
                    // The task is still working, so the steer goes back to
                    // pending for the next tick instead of being lost; only
                    // an ended task's steer is dropped.
                    tracing::warn!(%error, task = %steer.task, steer = %steer.id, "a pending task steer could not be delivered; it stays pending");
                    let _ = self.store.requeue_steer(&steer.id).await;
                }
            }
        }
        Ok(delivered)
    }

    async fn stop_tree(&self, id: &str) -> Result<Task> {
        // Guard the walk: a cycle in spawned edges (impossible through
        // `start`, which always forks a fresh context) must not loop.
        let mut queue = vec![id.to_string()];
        let mut seen = std::collections::HashSet::new();
        let mut order: Vec<String> = Vec::new();
        while let Some(current) = queue.pop() {
            if !seen.insert(current.clone()) {
                continue;
            }
            order.push(current.clone());
            for child in self.store.children_of(&current).await? {
                queue.push(child.id);
            }
        }
        // Deepest first: reverse discovery order puts leaves before roots.
        let mut settled = None;
        for victim in order.iter().rev() {
            // Close the steers entry before aborting, so no steer can
            // register after the runner is stopped (a steer already
            // holding the lock registers first, and its slot drops here
            // with the entry). The aborted runner never reaches its own
            // removal, so this is its end-of-run cleanup for stops.
            self.steers.lock().await.remove(victim);
            if let Some(handle) = self.running.lock().unwrap().remove(victim) {
                handle.abort();
            }
            let task = self.store.finish_stopped(victim).await?;
            // A stopped task's own episode was aborted with its run;
            // its ending is this settled episode, named by task id.
            tracing::event!(name: "task.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, trace.episode_name = "task", trace.conversation = task.context.as_str(), task.id = task.id.as_str(), task.outcome = "stopped", task.parent = task.parent.as_deref().unwrap_or_default(), error = "");
            self.push(victim).await;
            if victim == id {
                settled = Some(task);
            }
        }
        settled.ok_or_else(|| Error::Tool(format!("no task `{id}`")))
    }

    /// `task` with `action` start.
    async fn start_action(&self, arguments: &Value, place: &str) -> Result<Value> {
        let brief = text(arguments, "brief")?;
        let profile = arguments.get("profile").and_then(Value::as_str);
        let model = arguments
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("offline");
        let title = arguments.get("title").and_then(Value::as_str);
        let with_title = match title {
            Some(title) => format!("{title}\n{brief}"),
            None => brief.to_string(),
        };
        let task = self.start(Some(place), &with_title, profile, model).await?;
        Ok(Value::String(format!(
            "task {} started in {}:\n{}",
            task.id, task.context, task.brief
        )))
    }

    /// `task` with `action` list.
    async fn list_action(&self) -> Result<Value> {
        let tasks = self.store.all().await?;
        if tasks.is_empty() {
            return Ok(Value::String("No tasks yet.".to_string()));
        }
        let lines: Vec<String> = tasks
            .iter()
            .map(|task| {
                format!(
                    "{} [{}] {} — {}",
                    task.id,
                    task.state,
                    task.context,
                    first_line(&task.brief)
                )
            })
            .collect();
        Ok(Value::String(lines.join("\n")))
    }

    /// `task` with `action` result.
    async fn result_action(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "task")?;
        let task = self
            .store
            .task(id)
            .await?
            .ok_or_else(|| Error::Tool(format!("no task `{id}`")))?;
        let head = format!(
            "{} [{}] in {}:\n{}",
            task.id, task.state, task.context, task.brief
        );
        let body = match (&task.outcome, &task.result, &task.error) {
            (_, Some(result), _) => result.clone(),
            (_, None, Some(error)) => format!("It could not answer: {error}"),
            _ => "No final message yet.".to_string(),
        };
        Ok(Value::String(format!("{head}\n{body}")))
    }

    /// `task` with `action` wait.
    async fn wait_action(&self, arguments: &Value) -> Result<Value> {
        let ids: Vec<String> = arguments
            .get("tasks")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        if ids.is_empty() {
            return Err(Error::Tool(
                "wait takes `tasks`: the ids to wait for".into(),
            ));
        }
        let any = arguments.get("any").and_then(Value::as_bool) == Some(true);
        let seconds = arguments
            .get("seconds")
            .and_then(Value::as_f64)
            .map(Duration::from_secs_f64)
            .unwrap_or(WAIT_DEFAULT)
            .min(WAIT_CEILING);
        let deadline = tokio::time::Instant::now() + seconds;
        loop {
            let mut ended: Vec<Task> = Vec::new();
            let mut pending = 0usize;
            for id in &ids {
                match self.store.task(id).await? {
                    Some(task) if task.outcome.is_some() => ended.push(task),
                    Some(_) => pending += 1,
                    None => {
                        return Err(Error::Tool(format!("no task `{id}`")));
                    }
                }
            }
            if pending == 0 || (any && !ended.is_empty()) {
                let lines: Vec<String> = ended
                    .iter()
                    .map(|task| match (&task.outcome, &task.result, &task.error) {
                        (Some(outcome), _, Some(error)) if outcome == "failed" => {
                            format!("{} failed: {error}", task.id)
                        }
                        (_, Some(result), _) => format!("{}: {}", task.id, result.trim()),
                        _ => format!("{} ended ({:?})", task.id, task.outcome),
                    })
                    .collect();
                return Ok(Value::String(lines.join("\n")));
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(Value::String(format!(
                    "still working after {}s: {}. The task keeps running in the background and its end \
                     will wake this conversation with its result — end your turn and relay it then \
                     instead of waiting again; only an explicit `seconds` asks to wait longer.",
                    seconds.as_secs(),
                    ids.join(", ")
                )));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// `task` with `action` steer.
    async fn steer_action(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "task")?;
        let message = text(arguments, "message")?;
        if message.trim().is_empty() {
            return Err(Error::Tool(
                "steer takes `message`: what to say to the task, non-empty".into(),
            ));
        }
        let task = self.steer(id, Message::say(message)).await?;
        Ok(Value::String(format!(
            "task {} steered — it reads this at its next step boundary and keeps working on the same conversation:\n{}",
            task.id,
            first_line(message)
        )))
    }

    /// `task` with `action` stop.
    async fn stop_action(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "task")?;
        let task = self.stop(id).await?;
        Ok(Value::String(format!("{} stopped.", task.id)))
    }

    /// `task` with `action` revive.
    async fn revive_action(&self, arguments: &Value) -> Result<Value> {
        let id = text(arguments, "task")?;
        let task = self.revive(id).await?;
        Ok(Value::String(format!(
            "task {} revived in {}:\n{}",
            task.id, task.context, task.brief
        )))
    }
}

/// Partition a drained task's steer slots into the ones the finished
/// turn already took and the ones still pending: a resolved slot
/// (`Ok`) was taken — its answer is the finished turn's answer, which
/// already includes the steer — and a closed slot (`Err(Closed)`, its
/// sender dropped) can never be answered, so both drop; an empty slot
/// is a steer the turn did not take, and stays pending for the runner
/// to await as a continuation. Returns how many resolved or closed,
/// and the pending slots in order.
fn partition_steers(
    receivers: Vec<oneshot::Receiver<Reply>>,
) -> (usize, Vec<oneshot::Receiver<Reply>>) {
    let mut resolved = 0;
    let mut pending = Vec::new();
    for mut receiver in receivers {
        match receiver.try_recv() {
            Ok(_) | Err(oneshot::error::TryRecvError::Closed) => resolved += 1,
            Err(oneshot::error::TryRecvError::Empty) => pending.push(receiver),
        }
    }
    (resolved, pending)
}

fn first_line(text: &str) -> String {
    let line = text
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("(empty)");
    let clipped: String = line.chars().take(150).collect();
    if line.chars().count() > 150 {
        format!("{clipped}…")
    } else {
        clipped
    }
}

fn text<'a>(arguments: &'a Value, key: &str) -> Result<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Tool(format!("this tool needs `{key}`, a string")))
}

/// An artifact record id's bare key, as `Artifacts::get` takes it; artifact
/// ids are sixteen hex characters with string keys.
fn bare_id(id: &surrealdb::types::RecordId) -> String {
    match &id.key {
        RecordIdKey::String(key) => key.clone(),
        other => format!("{other:?}"),
    }
}

/// The `StreamResponse`s a transition of `task` pushes, in stream order:
/// its artifacts as artifact updates when it answered — the bucket artifacts
/// its conversation carried (`bucket`, fetched by [`TaskTools::push`]), or,
/// when none link, the same synthetic `<id>:result` artifact `tasks/get`
/// renders — then the status update: a failed task's reason as its status
/// message, as on the wire.
fn push_events(task: &Task, bucket: Vec<::a2a::Artifact>) -> Vec<::a2a::StreamResponse> {
    use ::a2a::{
        Artifact, Message, Part, Role, StreamResponse, TaskArtifactUpdateEvent, TaskStatus,
        TaskStatusUpdateEvent,
    };
    let state = crate::wire::task_state(&task.state);
    let mut events = Vec::new();
    let update = |artifact: Artifact| {
        StreamResponse::ArtifactUpdate(TaskArtifactUpdateEvent {
            task_id: task.id.clone(),
            context_id: task.context.clone(),
            artifact,
            append: Some(false),
            last_chunk: Some(true),
            metadata: None,
        })
    };
    if bucket.is_empty() {
        if let Some(result) = &task.result {
            events.push(update(Artifact {
                artifact_id: format!("{}:result", task.id),
                name: Some("result".to_string()),
                description: None,
                parts: vec![Part::text(result.clone())],
                metadata: None,
                extensions: None,
            }));
        }
    } else {
        events.extend(bucket.into_iter().map(update));
    }
    let message = match (&task.error, &state) {
        (Some(error), ::a2a::TaskState::Failed) => {
            let mut message = Message::new(Role::Agent, vec![Part::text(error.clone())]);
            message.context_id = Some(task.context.clone());
            message.task_id = Some(task.id.clone());
            Some(message)
        }
        _ => None,
    };
    events.push(StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
        task_id: task.id.clone(),
        context_id: task.context.clone(),
        status: TaskStatus {
            state,
            message,
            timestamp: None,
        },
        metadata: None,
    }));
    events
}

/// The `Authorization` value a push carries: its `AuthenticationInfo`
/// (`<scheme> <credentials>`, spec §4.3.3) when the config named one,
/// else the legacy bearer token.
fn push_authorization(push: &Push) -> Option<String> {
    match (&push.auth_scheme, &push.auth_credentials) {
        (Some(scheme), Some(credentials)) => Some(format!("{scheme} {credentials}")),
        (Some(scheme), None) => Some(scheme.clone()),
        (None, _) => push.token.as_ref().map(|token| format!("Bearer {token}")),
    }
}

#[async_trait]
impl ToolHost for TaskTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut tools = self.inner.definitions().await?;
        tools.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        tools.push(self.definition());
        Ok(tools)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        if name != "task" {
            return self.inner.execute(name, arguments).await;
        }
        // Tools are context-free: the model copies the place it works for,
        // exactly as `send` does. `place` defaults to the task's parent
        // key when given; start requires it (or a brief-only fresh task).
        let place = arguments.get("place").and_then(Value::as_str);
        match arguments.get("action").and_then(Value::as_str) {
            Some("start") => {
                let place = place.ok_or_else(|| {
                    Error::Tool("start takes `place`: the conversation it forks from".into())
                })?;
                self.start_action(arguments, place).await
            }
            Some("list") => self.list_action().await,
            Some("result") => self.result_action(arguments).await,
            Some("wait") => self.wait_action(arguments).await,
            Some("stop") => self.stop_action(arguments).await,
            Some("steer") => self.steer_action(arguments).await,
            Some("revive") => self.revive_action(arguments).await,
            Some(other) => Err(Error::Tool(format!(
                "`task` actions are start, list, result, wait, stop, steer and revive, not `{other}`"
            ))),
            None => Err(Error::Tool("`task` takes an `action`".into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression (kaguya, 2026-12-14): a spawned task's progress was said
    /// at its `<parent>/<ulid>` context, which no platform can address, so
    /// every step of its turn was dropped. The root place is what strips
    /// back to the place a person sees — and a numeric segment is a
    /// platform snowflake, never a task suffix, even at 26 digits where
    /// digits alone would parse as a ULID.
    #[test]
    fn a_spawned_tasks_context_strips_to_the_place_it_forked_from() {
        let ulid = "01M9T3DAZ8T5K6Z3E67D8V0H55";
        assert_eq!(ulid::Ulid::from_string(ulid).is_ok(), true, "{ulid}");
        // A plain context is already its own root place.
        assert_eq!(
            parent_place("discord:#1472633405316268043"),
            "discord:#1472633405316268043"
        );
        // One ULID suffix, and a nested task's two, strip to the root.
        assert_eq!(
            parent_place(&format!("discord:#1472633405316268043/{ulid}")),
            "discord:#1472633405316268043"
        );
        assert_eq!(
            parent_place(&format!("discord:#1472633405316268043/{ulid}/{ulid}")),
            "discord:#1472633405316268043"
        );
        // Not a task suffix: a snowflake segment, short or 26 digits.
        assert_eq!(
            parent_place("discord:#1472633405316268043/123456789012345678"),
            "discord:#1472633405316268043/123456789012345678"
        );
        assert_eq!(
            parent_place("discord:#1472633405316268043/12345678901234567890123456"),
            "discord:#1472633405316268043/12345678901234567890123456"
        );
        // A standalone task has no parent place; no `/`, nothing strips.
        assert_eq!(
            parent_place(&format!("task:{ulid}")),
            format!("task:{ulid}")
        );
        // The rule is platform-blind: a terminal task forks the same way.
        assert_eq!(
            parent_place(&format!("terminal:kaguya/{ulid}")),
            "terminal:kaguya"
        );
    }

    /// A webhook receiver parses what it is POSTed with an A2A
    /// `StreamResponse` reader (spec §4.3.3), so the pushed shape is a
    /// wire contract, not a courtesy dump: a status update in spec
    /// state words, the answer as an artifact update before it, and
    /// the config's `AuthenticationInfo` as the authorization.
    #[test]
    fn a_pushed_transition_is_a_stream_response_with_its_authentication() {
        let task = Task {
            id: "child:1".to_string(),
            context: "discord:#x/1".to_string(),
            parent: None,
            brief: "the brief".to_string(),
            profile: None,
            model: "offline/offline".to_string(),
            state: "done".to_string(),
            outcome: Some("answered".to_string()),
            result: Some("the answer".to_string()),
            error: None,
        };
        let events = push_events(&task, Vec::new());
        let bodies: Vec<String> = events
            .iter()
            .map(|event| serde_json::to_string(event).expect("renderable"))
            .collect();
        assert!(bodies[0].contains("\"artifactUpdate\""), "{}", bodies[0]);
        assert!(bodies[1].contains("\"statusUpdate\""), "{}", bodies[1]);
        assert!(bodies[1].contains("TASK_STATE_COMPLETED"), "{}", bodies[1]);
        // The receiver's reader accepts what the poster sends.
        for body in &bodies {
            let _: ::a2a::StreamResponse =
                serde_json::from_str(body).expect("a receiver can parse it");
        }

        let push = Push {
            id: "task_push:1".to_string(),
            task: task.id.clone(),
            url: "http://127.0.0.1/hook".to_string(),
            token: Some("legacy".to_string()),
            auth_scheme: Some("Bearer".to_string()),
            auth_credentials: Some("secret-token".to_string()),
        };
        assert_eq!(
            push_authorization(&push).as_deref(),
            Some("Bearer secret-token")
        );
        let legacy = Push {
            auth_scheme: None,
            auth_credentials: None,
            ..push
        };
        assert_eq!(
            push_authorization(&legacy).as_deref(),
            Some("Bearer legacy")
        );
    }

    /// The drain's partition, on real channels. Pins two pieces of the
    /// end-of-task race: a steer the finishing turn took (its slot
    /// resolved with that turn's answer) must be dropped, never re-asked
    /// as a continuation turn — and a pending steer must survive the
    /// drain untouched, still answerable, or settling would lose it.
    /// A closed slot (its sender dropped) is dropped with the taken ones.
    #[tokio::test]
    async fn a_drained_steer_partition_drops_taken_and_closed_and_keeps_pending() {
        use crate::channels::Answer;

        let (taken_tx, taken) = oneshot::channel::<Reply>();
        let (pending_tx, pending) = oneshot::channel::<Reply>();
        let (closed_tx, closed) = oneshot::channel::<Reply>();
        taken_tx
            .send(Ok(Arc::new(Answer::new("m1", "the turn took it"))))
            .expect("the turn answers its waiter");
        drop(closed_tx);

        let (resolved, mut surviving) = partition_steers(vec![taken, pending, closed]);
        assert_eq!(resolved, 2, "taken and closed both drop");
        assert_eq!(surviving.len(), 1, "only the pending steer survives");

        // The survivor is the pending channel itself, still live: what
        // the runner awaits as the continuation turn answers it.
        pending_tx
            .send(Ok(Arc::new(Answer::new("m2", "still working"))))
            .expect("the pending slot was not dropped");
        let answer = surviving
            .pop()
            .expect("one pending")
            .await
            .expect("the channel is open")
            .expect("the continuation answered");
        assert_eq!(answer.text, "still working");
    }
}
