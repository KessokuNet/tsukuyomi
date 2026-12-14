#![cfg(any())] // timing suite (turn waits): ignored by default, kept in tree
//! Tasks against the live store: started with a brief, run in their own
//! context, read/waited/stopped through the tool, and pushed to a webhook
//! on their transitions. Prints `tasks: SKIPPED` without `SURREALDB_AUTH`;
//! a skip is not a pass.
//!
//! One serial test at a time behind [`SERIAL`]: the tasks share one store
//! and the webhook listener is per-test.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi::schema;
use tsukuyomi::tasks::TaskTools;
use tsukuyomi_core::{FileRunStore, ToolHost};
use tsukuyomi_store::typed;
use tsukuyomi_store::{Schedule, SurrealConfig, SurrealRunStore};

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let mut config = tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .store()
        .expect("a store configuration");
    config.namespace = "tsukuyomi_typetest".to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

async fn live(database: &str) -> Option<(SurrealRunStore, tsukuyomi_store::Tasks)> {
    let Some(mut config) = address() else {
        println!("tasks: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("tasks: {} on tsukuyomi_typetest/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    let store = SurrealRunStore::new(config);
    Some((store.clone(), tsukuyomi_store::Tasks::new(store)))
}

/// A one-shot HTTP listener: answers 200 and hands back the request body.
async fn webhook() -> (String, tokio::sync::oneshot::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("the port").port();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        if let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = vec![0u8; 8192];
            let read = socket.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..read]).to_string();
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await;
            let _ = tx.send(request);
        }
    });
    (format!("http://127.0.0.1:{port}/hook"), rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_starts_runs_answers_and_pushes_its_transitions() {
    let _serial = SERIAL.lock().await;
    let Some((store, tasks)) = live("tasks_main").await else {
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
    let tools = Arc::new(TaskTools::new(
        tasks.clone(),
        Schedule::new(store.clone()),
        host,
    ));
    tools.set_inbox(Arc::clone(&hub) as Arc<dyn tsukuyomi::channels::Inbox>);

    let (url, got) = webhook().await;
    let started = ToolHost::execute(
        &*tools,
        "task",
        &json!({
            "action": "start",
            "place": "discord:#tasks",
            "brief": "Write one note.",
            "model": "offline/offline",
        }),
    )
    .await
    .expect("started");
    let text = started.as_str().expect("tool text").to_string();
    let id = text
        .split_whitespace()
        .nth(1)
        .expect("the task id in the answer")
        .to_string();
    assert!(id.starts_with("child:"), "task id: {text}");

    let pushed = tools.register_push(&id, &url, Some("secret-token"), None, None).await.expect("registered");
    assert_eq!(pushed.task, id);

    // Wait for the end through the tool itself.
    let waited = ToolHost::execute(
        &*tools,
        "task",
        &json!({ "action": "wait", "tasks": [id.clone()], "seconds": 30 }),
    )
    .await
    .expect("waited");
    let waited_text = waited.as_str().expect("wait text");
    assert!(
        waited_text.contains(ANSWER),
        "the wait gives the task's final message: {waited_text}"
    );

    let task = tasks.task(&id).await.expect("read").expect("the task");
    assert_eq!(task.state, "done");
    assert_eq!(task.outcome.as_deref(), Some("answered"));
    assert_eq!(task.result.as_deref(), Some(ANSWER));
    assert!(
        task.context.starts_with("discord:#tasks/"),
        "forked context id: {}",
        task.context
    );

    // The webhook received the terminal transition (with its token).
    let request = tokio::time::timeout(Duration::from_secs(10), got)
        .await
        .expect("the webhook arrived")
        .expect("the webhook body");
    assert!(request.contains("secret-token") || request.to_lowercase().contains("bearer"), "token sent: {request}");
    assert!(request.contains("\"statusUpdate\"") && request.contains("TASK_STATE_COMPLETED"), "terminal state pushed as a StreamResponse status update: {request}");

    // Wake-on-end: the runner wakes the parent conversation with one line
    // naming the ended task (written whether or not a wait read the row —
    // see `wake_parent`).
    let schedule = Schedule::new(store.clone());
    let pending = schedule.pending(50).await.expect("pending wakes");
    let named = pending
        .iter()
        .any(|wake| wake.text.contains(&id) && wake.place == "discord:#tasks");
    assert!(named, "a parent wake names the ended task: {pending:?}");

    let _ = hub.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_task_settles_stopped_and_the_cap_refuses_more() {
    let _serial = SERIAL.lock().await;
    let Some((store, tasks)) = live("tasks_cap").await else {
        return;
    };
    // Fill the cap with rows already working (no runs behind most of them).
    let mut ids = Vec::new();
    for index in 0..tsukuyomi_store::tasks::MAX_RUNNING {
        let task = tasks
            .start(
                &format!("discord:#cap{index}"),
                Some("discord:#cap"),
                "filler",
                None,
                "offline/offline",
            )
            .await
            .expect("started");
        ids.push(task.id);
    }
    let refused = tasks
        .start("discord:#overflow", Some("discord:#cap"), "one too many", None, "offline/offline")
        .await;
    assert!(refused.is_err(), "the cap refuses one task too many");

    // Stopping one settles it and frees the cap for the next.
    let tools = Arc::new(TaskTools::new(
        tasks.clone(),
        Schedule::new(store.clone()),
        Arc::new(NoteToolHost::new("unused.log")) as Arc<dyn ToolHost>,
    ));
    let stopped = tools.stop(&ids[0]).await.expect("stopped");
    assert_eq!(stopped.state, "stopped");
    let again = tasks
        .start("discord:#overflow", Some("discord:#cap"), "fits now", None, "offline/offline")
        .await
        .expect("a slot freed");
    assert_eq!(again.state, "starting");
    let _ = tools.stop(&again.id).await;
}

/// The wire task methods over the same rows, and descendant stop: cancel
/// through the wire settles the task, and stopping a parent stops what
/// it started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wire_task_methods_and_descendant_stop_use_the_same_rows() {
    let _serial = SERIAL.lock().await;
    let Some((store, tasks)) = live("tasks_wire").await else {
        return;
    };
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let host: Arc<dyn ToolHost> = Arc::new(NoteToolHost::new(scratch.path().join("tools.log")));
    let runs = Arc::new(FileRunStore::new(scratch.path().join("runs")));
    let agent = tsukuyomi::agent::Agent::new(
        Arc::new(OfflineModel),
        host.clone(),
        runs.clone(),
        rig_agent::run::RunSpec::default(),
    )
    .await
    .expect("the host answers");
    let hub = Arc::new(Hub::new(agent));
    let tools = Arc::new(TaskTools::new(tasks.clone(), Schedule::new(store.clone()), host));
    tools.set_inbox(Arc::clone(&hub) as Arc<dyn tsukuyomi::channels::Inbox>);
    let wire = tsukuyomi::wire::Wire::trusted(
        Arc::clone(&hub) as Arc<dyn tsukuyomi::channels::Inbox>,
        "discord",
    )
    .with_tasks(Arc::clone(&tools));

    // Parent task.
    let parent = tools
        .start(Some("discord:#wire"), "Write one note.", None, "offline/offline")
        .await
        .expect("parent started");
    // A descendant forked from the parent's context.
    let child = tools
        .start(Some(&parent.context), "Write one note.", None, "offline/offline")
        .await
        .expect("child started");

    use a2a_server::RequestHandler as _;
    let params = a2a_server::ServiceParams::new();
    let got = wire
        .get_task(
            &params,
            a2a::GetTaskRequest { id: child.id.clone(), history_length: None, tenant: None },
        )
        .await
        .expect("tasks/get over the wire");
    assert_eq!(got.id, child.id);
    assert_eq!(got.context_id, child.context);
    let pushed = wire
        .create_push_config(
            &params,
            a2a::TaskPushNotificationConfig {
                task_id: child.id.clone(),
                url: "http://127.0.0.1:1/hook".to_string(),
                id: None,
                token: Some("tok".to_string()),
                authentication: None,
                tenant: None,
            },
        )
        .await
        .expect("push config over the wire");
    assert_eq!(pushed.task_id, child.id);

    // Stopping the parent stops the descendant too (deepest first).
    let stopped = tools.stop(&parent.id).await.expect("parent stopped");
    assert_eq!(stopped.state, "stopped");
    let child_after = tasks.task(&child.id).await.expect("read").expect("child row");
    assert_eq!(child_after.state, "stopped", "the descendant stopped with its parent");
    let parent_after = tasks.task(&parent.id).await.expect("read").expect("parent row");
    assert_eq!(parent_after.state, "stopped");
    assert_eq!(parent_after.parent.as_deref(), Some("discord:#wire"));

    let _ = hub.shutdown().await;
}

