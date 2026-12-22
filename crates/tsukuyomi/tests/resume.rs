//! A task a previous process left working is resumed at startup, not
//! settled failed: against the live store, seeded as a dead process
//! left it, then re-driven by a fresh runner over the same store
//! (`TaskTools::resume_working`). Prints `resume: SKIPPED` without
//! `SURREALDB_AUTH`; a skip is not a pass. This lives outside
//! `tests/tasks.rs` because that suite is a deliberately disabled
//! timing suite (`#![cfg(any())]`) — a regression test there would
//! never run. The spawned-parent, parent-wake, revive and
//! cross-process-steer scenarios below share this harness, each on its
//! own database (`tasks_parent`, `tasks_wake`, `tasks_revive`,
//! `tasks_xsteer`) so they may run beside the resume one.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use serde_json::json;
use tsukuyomi::channels::{Hub, Message};
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi::schema;
use tsukuyomi::tasks::TaskTools;
use tsukuyomi_core::{Error, FileRunStore, Model, ModelReply, ToolHost};
use tsukuyomi_store::typed;
use tsukuyomi_store::{Schedule, SurrealConfig, SurrealRunStore};

const NAMESPACE: &str = "tsukuyomi_typetest";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let mut config = tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .store()
        .expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

async fn live(database: &str) -> Option<(SurrealRunStore, tsukuyomi_store::Tasks)> {
    let Some(mut config) = address() else {
        println!("resume: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("resume: {} on {NAMESPACE}/{database}", config.url);
    // As in tests/arrival.rs: parallel tests on a fresh server can meet
    // a catalog transaction conflict; the setup is idempotent, so a
    // bounded retry is the honest answer.
    let mut attempt = 0;
    let db = loop {
        attempt += 1;
        match typed::connect(&config).await {
            Ok(db) => break db,
            Err(error) if attempt < 12 => {
                eprintln!("resume connect attempt {attempt} for {database}: {error}; retrying");
                tokio::time::sleep(std::time::Duration::from_millis(150 * attempt)).await;
            }
            Err(error) => panic!("a connection after {attempt} attempts: {error}"),
        }
    };
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    let store = SurrealRunStore::new(config);
    Some((store.clone(), tsukuyomi_store::Tasks::new(store)))
}

/// The restart regression, pinned: a task a previous process left
/// `working` is re-driven at startup (`resume_working`) through the
/// ordinary run path — resumed from its checkpointed context and settled
/// answered — never settled failed on the store behind the runner's back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_left_working_by_a_previous_process_is_resumed_not_settled_failed() {
    let Some((store, tasks)) = live("tasks_resume").await else {
        return;
    };
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");
    let host: Arc<dyn ToolHost> = Arc::new(NoteToolHost::new(&log));
    let runs = Arc::new(FileRunStore::new(scratch.path().join("runs")));
    let agent = tsukuyomi::agent::Agent::new(
        Arc::new(OfflineModel),
        host.clone(),
        runs.clone(),
        rig_agent::run::RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue");
    let hub = Arc::new(Hub::new(agent));
    // A fresh runner over the shared store, as a restarted process builds:
    // it has run nothing, and the row below predates it.
    let tools = Arc::new(TaskTools::new(
        tasks.clone(),
        Schedule::new(store.clone()),
        host,
    ));
    tools.set_inbox(Arc::clone(&hub) as Arc<dyn tsukuyomi::channels::Inbox>);

    assert_eq!(
        tools.resume_working().await,
        0,
        "nothing working, nothing resumed"
    );

    // Seed the previous process's leftover directly through the store,
    // without running it: started, marked working, then abandoned.
    let seeded = tasks
        .start(
            &format!("discord:#resume/{}", tsukuyomi::id()),
            Some("discord:#resume"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("seeded");
    tasks
        .mark_working(&seeded.id)
        .await
        .expect("marked working");

    assert_eq!(tools.resume_working().await, 1, "the orphan was re-driven");

    let waited = ToolHost::execute(
        &*tools,
        "task",
        &json!({ "action": "wait", "tasks": [seeded.id.clone()], "seconds": 30 }),
    )
    .await
    .expect("waited");
    let waited_text = waited.as_str().expect("wait text");
    assert!(
        waited_text.contains(ANSWER),
        "the resumed task answered with the model's answer: {waited_text}"
    );

    let task = tasks
        .task(&seeded.id)
        .await
        .expect("read")
        .expect("the task");
    assert_eq!(
        task.state, "done",
        "resumed to an end, not settled failed at startup"
    );
    assert_eq!(task.outcome.as_deref(), Some("answered"));
    assert_eq!(task.result.as_deref(), Some(ANSWER));

    let _ = hub.shutdown().await;
}

/// A model that fails every call while `fail` stands and otherwise defers to
/// [`OfflineModel`]: the flap between the two is what lets one rig settle a
/// task failed and later revive it into an answer.
struct FlapModel {
    fail: Arc<AtomicBool>,
}

#[async_trait]
impl Model for FlapModel {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(Error::Model("provider exploded".to_string()));
        }
        OfflineModel.complete(request).await
    }
}

/// A runner over the shared store on `model`, as the resumed test above
/// builds inline: the tools, their hub, and the scratch dir the note log
/// and run store live in (kept alive by the caller).
async fn rig(
    store: SurrealRunStore,
    tasks: &tsukuyomi_store::Tasks,
    model: Arc<dyn Model>,
) -> (
    tempfile::TempDir,
    Arc<TaskTools>,
    Arc<Hub<tsukuyomi::agent::Agent>>,
) {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let host: Arc<dyn ToolHost> = Arc::new(NoteToolHost::new(scratch.path().join("tools.log")));
    let runs = Arc::new(FileRunStore::new(scratch.path().join("runs")));
    let agent = tsukuyomi::agent::Agent::new(
        model,
        host.clone(),
        runs,
        rig_agent::run::RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue");
    let hub = Arc::new(Hub::new(agent));
    let tools = Arc::new(TaskTools::new(tasks.clone(), Schedule::new(store), host));
    tools.set_inbox(Arc::clone(&hub) as Arc<dyn tsukuyomi::channels::Inbox>);
    (scratch, tools, hub)
}

/// The pending `child` wake naming `task_id` at `place`, polled for: the
/// runner writes it just after the row settles, so a `wait` that saw the
/// settle can still race ahead of the wake row.
async fn pending_child_wake(
    schedule: &Schedule,
    place: &str,
    task_id: &str,
) -> tsukuyomi_store::schedule::Pending {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let pending = schedule.pending(50).await.expect("pending wakes");
        if let Some(wake) = pending.iter().find(|wake| {
            wake.reason == "child" && wake.place == place && wake.text.contains(task_id)
        }) {
            return wake.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no child wake for {task_id} at {place} within 10s; pending: {pending:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The Bug 1 regression, pinned at the store: a spawned task reports the
/// conversation that started it as its parent, on every read path that
/// shares the task SELECT (`task`, `working`, `all`, `children_of`).
/// The old SELECT correlated its subquery on `$self`, which inside the
/// subquery is the spawned edge itself, so `parent` always read back
/// `None` and no settled task ever woke its parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spawned_task_reports_its_parent_conversation() {
    let Some((_store, tasks)) = live("tasks_parent").await else {
        return;
    };
    // A task seeded straight through the store, as a live parent left it:
    // forked from a plain place, never run by a runner in this process.
    let plain = tasks
        .start(
            &format!("discord:#parent/{}", tsukuyomi::id()),
            Some("discord:#parent"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("seeded");
    assert_eq!(
        plain.parent.as_deref(),
        Some("discord:#parent"),
        "start's read-back names the parent"
    );
    let read = tasks
        .task(&plain.id)
        .await
        .expect("read")
        .expect("the task");
    assert_eq!(
        read.parent.as_deref(),
        Some("discord:#parent"),
        "task() parent"
    );
    let working = tasks.working().await.expect("working");
    assert_eq!(
        working
            .iter()
            .find(|task| task.id == plain.id)
            .and_then(|task| task.parent.as_deref()),
        Some("discord:#parent"),
        "working() parent"
    );
    let all = tasks.all().await.expect("all");
    assert_eq!(
        all.iter()
            .find(|task| task.id == plain.id)
            .and_then(|task| task.parent.as_deref()),
        Some("discord:#parent"),
        "all() parent"
    );

    // A task forked from another task: the parent is that task's own
    // conversation key, and `children_of` walks the same edge.
    let child = tasks
        .start(
            &format!("{}/{}", plain.context, tsukuyomi::id()),
            Some(&plain.context),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("seeded child");
    assert_eq!(child.parent.as_deref(), Some(plain.context.as_str()));
    let children = tasks.children_of(&plain.id).await.expect("children");
    let found = children
        .iter()
        .find(|task| task.id == child.id)
        .expect("the child among its parent's children");
    assert_eq!(
        found.parent.as_deref(),
        Some(plain.context.as_str()),
        "children_of() parent"
    );
}

/// Bug 1 at the runner: a task whose model always fails settles `failed`
/// AND wakes its parent — a pending wake row with reason `child` at the
/// parent place, carrying the "could not answer" line. Before the parent
/// fix the settle happened but the wake silently never did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_task_wakes_its_parent() {
    let Some((store, tasks)) = live("tasks_wake").await else {
        return;
    };
    let model: Arc<dyn Model> = Arc::new(FlapModel {
        fail: Arc::new(AtomicBool::new(true)),
    });
    let (_scratch, tools, hub) = rig(store.clone(), &tasks, model).await;

    let started = tools
        .start(
            Some("discord:#wake"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("started");
    assert_eq!(
        started.parent.as_deref(),
        Some("discord:#wake"),
        "the started task names its parent"
    );

    let waited = ToolHost::execute(
        &*tools,
        "task",
        &json!({ "action": "wait", "tasks": [started.id.clone()], "seconds": 30 }),
    )
    .await
    .expect("waited");
    let waited_text = waited.as_str().expect("wait text");
    assert!(
        waited_text.contains("failed"),
        "the wait reports the failure: {waited_text}"
    );

    let task = tasks
        .task(&started.id)
        .await
        .expect("read")
        .expect("the task");
    assert_eq!(task.state, "failed");
    assert_eq!(task.outcome.as_deref(), Some("failed"));
    assert_eq!(task.parent.as_deref(), Some("discord:#wake"));
    // The agent wraps a failed turn generically (the model's own words do
    // not survive into the task error), so what is pinned here is that a
    // failure stands on the row at all — the wake below is where the
    // parent reads that the task could not answer.
    assert!(
        task.error.as_deref().is_some_and(|error| !error.is_empty()),
        "the failure is recorded on the row: {:?}",
        task.error
    );

    let wake = pending_child_wake(&Schedule::new(store), "discord:#wake", &started.id).await;
    assert!(
        wake.text.contains("could not answer"),
        "the wake carries the could-not-answer line: {}",
        wake.text
    );

    let _ = hub.shutdown().await;
}

/// Bug 2, pinned: a task settled failed — as an earlier restart used to
/// settle the tasks it found working — can be revived by id. It re-runs
/// from its brief in its own conversation through the ordinary runner,
/// settles answered with its new result, and wakes its parent again;
/// a task that has not ended is refused by name, never double-run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_task_can_be_revived_and_wakes_its_parent_again() {
    let Some((store, tasks)) = live("tasks_revive").await else {
        return;
    };
    let fail = Arc::new(AtomicBool::new(true));
    let model: Arc<dyn Model> = Arc::new(FlapModel {
        fail: Arc::clone(&fail),
    });
    let (_scratch, tools, hub) = rig(store.clone(), &tasks, model).await;

    // The dead task: seeded and settled failed by the store alone, the
    // way a previous process's restart left it — never run by this rig.
    let seeded = tasks
        .start(
            &format!("discord:#revive/{}", tsukuyomi::id()),
            Some("discord:#revive"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("seeded");
    let dead = tasks
        .finish_failed(&seeded.id, "provider exploded")
        .await
        .expect("settled failed");
    assert_eq!(dead.state, "failed");
    assert_eq!(dead.outcome.as_deref(), Some("failed"));
    assert_eq!(dead.parent.as_deref(), Some("discord:#revive"));

    // A task that has not ended is refused, naming its state.
    let running = tasks
        .start(
            &format!("discord:#revive/{}", tsukuyomi::id()),
            Some("discord:#revive"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("seeded running");
    tasks
        .mark_working(&running.id)
        .await
        .expect("marked working");
    let refused = tools
        .revive(&running.id)
        .await
        .expect_err("a running task is not revived");
    assert!(
        refused.to_string().contains("working"),
        "the refusal names the running state: {refused}"
    );
    let still = tasks
        .task(&running.id)
        .await
        .expect("read")
        .expect("the task");
    assert_eq!(
        still.state, "working",
        "the refused revive left the row alone"
    );

    // Revive through the tool surface, with the model healed.
    fail.store(false, Ordering::SeqCst);
    let revived = ToolHost::execute(
        &*tools,
        "task",
        &json!({ "action": "revive", "task": seeded.id.clone() }),
    )
    .await
    .expect("revived");
    let revived_text = revived.as_str().expect("revive text");
    assert!(
        revived_text.contains("revived") && revived_text.contains(&seeded.id),
        "the tool answers the revival: {revived_text}"
    );

    let waited = ToolHost::execute(
        &*tools,
        "task",
        &json!({ "action": "wait", "tasks": [seeded.id.clone()], "seconds": 30 }),
    )
    .await
    .expect("waited");
    let waited_text = waited.as_str().expect("wait text");
    assert!(
        waited_text.contains(ANSWER),
        "the revived task answered with the model's answer: {waited_text}"
    );

    let task = tasks
        .task(&seeded.id)
        .await
        .expect("read")
        .expect("the task");
    assert_eq!(task.state, "done", "re-run to a new end, not left failed");
    assert_eq!(task.outcome.as_deref(), Some("answered"));
    assert_eq!(task.result.as_deref(), Some(ANSWER));
    assert_eq!(task.error, None, "the old failure is cleared");
    assert_eq!(task.parent.as_deref(), Some("discord:#revive"));

    // The revived settle wakes the parent again, answered this time: the
    // store-settled failure above wrote no wake, so this row is the
    // revival's alone.
    let wake = pending_child_wake(&Schedule::new(store), "discord:#revive", &seeded.id).await;
    assert!(
        wake.text.contains("finished"),
        "the wake carries the finished line: {}",
        wake.text
    );

    let _ = hub.shutdown().await;
}

/// A model whose first call blocks on a gate: it signals it was entered,
/// waits until the test opens the gate, then answers from the request —
/// "turned north" once the history carries the steer, and otherwise another
/// `note` tool call, so every tool batch gives the driver another steer
/// boundary to take the steer at (a bounded number, so a steer that never
/// arrives fails the wait instead of looping for ever). The gate is what
/// lets a second process steer the task while its first model call is still
/// in flight.
struct GatedModel {
    entered: Arc<AtomicBool>,
    gate: tokio::sync::watch::Receiver<bool>,
    batches: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl Model for GatedModel {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        self.entered.store(true, Ordering::SeqCst);
        let mut gate = self.gate.clone();
        let _ = gate.wait_for(|open| *open).await;
        let history: String = request
            .chat_history
            .iter()
            .map(|message| serde_json::to_string(&**message).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");
        if history.contains("head north") {
            return Ok(ModelReply::text("turned north"));
        }
        let batch = self.batches.fetch_add(1, Ordering::SeqCst);
        if batch < 20 {
            return ModelReply::tool_call(
                format!("call-{batch}"),
                "note",
                serde_json::json!({ "text": format!("waiting for the steer ({batch})") }),
            );
        }
        Ok(ModelReply::text(ANSWER))
    }
}

/// The cross-process steer regression, pinned: `TaskTools::steer` refused
/// "task {id} is not running in this process" whenever the task's runner
/// was not in the calling process, even though the task row was `working`
/// and its owner was alive. A task running in a different process sharing
/// the store must be steerable: the steerer writes a durable `task_steer`
/// row, the owner's clock delivery (`deliver_pending_steers`) hands it to
/// the live turn, and the task answers with the steer taken — while a
/// steer to the now-ended task is still refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_running_in_another_process_can_be_steered() {
    let Some((store, tasks)) = live("tasks_xsteer").await else {
        return;
    };
    let entered = Arc::new(AtomicBool::new(false));
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let gated: Arc<dyn Model> = Arc::new(GatedModel {
        entered: Arc::clone(&entered),
        gate: gate_rx,
        batches: std::sync::atomic::AtomicUsize::new(0),
    });
    let (_owner_scratch, owner_tools, owner_hub) = rig(store.clone(), &tasks, gated).await;

    let started = owner_tools
        .start(
            Some("discord:#xsteer"),
            "Write one note.",
            None,
            "offline/offline",
        )
        .await
        .expect("started");

    // Bounded-poll until the owner is inside its first model call and the
    // row reads working: the steer below is sent at a task that is alive
    // but whose runner this second process does not hold.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let row = tasks.task(&started.id).await.expect("read");
        let working = row.is_some_and(|task| task.state == "working");
        if entered.load(Ordering::SeqCst) && working {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the task never entered its model call working within 10s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The steerer: a second runner over the same store tasks handle, its
    // own hub never asked for this task — as another process sharing the
    // store would be.
    let offline: Arc<dyn Model> = Arc::new(OfflineModel);
    let (_steerer_scratch, steerer_tools, steerer_hub) = rig(store.clone(), &tasks, offline).await;
    steerer_tools
        .steer(&started.id, Message::say("head north instead"))
        .await
        .expect("a task working in another process can be steered");
    let pending = tasks.pending_steers(10).await.expect("pending steers");
    assert!(
        pending
            .iter()
            .any(|steer| steer.task == started.id && steer.text == "head north instead"),
        "the steer landed as a durable pending row: {pending:?}"
    );

    // The owner claims and delivers it into its live turn.
    assert_eq!(
        owner_tools
            .deliver_pending_steers()
            .await
            .expect("delivered"),
        1
    );

    gate_tx.send(true).expect("the gate opens");
    let waited = ToolHost::execute(
        &*owner_tools,
        "task",
        &json!({ "action": "wait", "tasks": [started.id.clone()], "seconds": 30 }),
    )
    .await
    .expect("waited");
    let waited_text = waited.as_str().expect("wait text");
    assert!(
        waited_text.contains("turned north"),
        "the task took the cross-process steer: {waited_text}"
    );

    let pending = tasks.pending_steers(10).await.expect("pending steers");
    assert!(
        !pending.iter().any(|steer| steer.task == started.id),
        "no steer is left pending for the ended task: {pending:?}"
    );
    let refused = steerer_tools
        .steer(&started.id, Message::say("head north again"))
        .await
        .expect_err("an ended task is refused a steer");
    assert!(
        refused.to_string().contains("ended"),
        "the refusal names the end: {refused}"
    );

    let _ = owner_hub.shutdown().await;
    let _ = steerer_hub.shutdown().await;
}
