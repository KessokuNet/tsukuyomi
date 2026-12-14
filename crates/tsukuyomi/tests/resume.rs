//! A task a previous process left working is resumed at startup, not
//! settled failed: against the live store, seeded as a dead process
//! left it, then re-driven by a fresh runner over the same store
//! (`TaskTools::resume_working`). Prints `resume: SKIPPED` without
//! `SURREALDB_AUTH`; a skip is not a pass. This lives outside
//! `tests/tasks.rs` because that suite is a deliberately disabled
//! timing suite (`#![cfg(any())]`) — a regression test there would
//! never run.

use std::sync::Arc;

use serde_json::json;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi::schema;
use tsukuyomi::tasks::TaskTools;
use tsukuyomi_core::{FileRunStore, ToolHost};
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

    assert_eq!(tools.resume_working().await, 0, "nothing working, nothing resumed");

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
    tasks.mark_working(&seeded.id).await.expect("marked working");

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

    let task = tasks.task(&seeded.id).await.expect("read").expect("the task");
    assert_eq!(task.state, "done", "resumed to an end, not settled failed at startup");
    assert_eq!(task.outcome.as_deref(), Some("answered"));
    assert_eq!(task.result.as_deref(), Some(ANSWER));

    let _ = hub.shutdown().await;
}
