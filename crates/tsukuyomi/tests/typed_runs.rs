//! The loop on the schema's rows: a turn checkpointed through one connection is finished
//! through another, and what is left is the transcript the schema describes.
//!
//! `tests/resume.rs` proves the checkpoint rule across two processes on the file store; this
//! proves the same rule on [`TypedRunStore`] against a live server, with a fresh client for
//! each half so nothing but the database is shared. Then it reads the rows back and checks
//! the store's own promises: one run, done and no longer open; the entries in `seq` order;
//! the count and the unread cursor advanced with the turn; and a save that would rewrite the
//! transcript refused.
//!
//! It needs a server and a credential, and it is skipped — loudly — without `SURREALDB_AUTH`.
//! It writes only to the scratch namespace `tsukuyomi_typetest`, database `typed_runs`, which it
//! removes and recreates, so it does not collide with `tests/roundtrip.rs`.

use rig_agent::run::RunSpec;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::types::SurrealValue;
use tsukuyomi::offline::{CONVERSATION, NoteToolHost, OfflineModel, PROMPT};
use tsukuyomi::schema;
use tsukuyomi_core::{Driver, RunConfig, RunStore, Stop, ToolHost, TurnState};
use tsukuyomi_store::model::{Conversation, Entry, Run, RunState};
use tsukuyomi_store::{SurrealConfig, TypedRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "typed_runs";

/// One test at a time on the shared scratch database: every test here
/// removes and recreates `typed_runs`, so run in parallel one drops the
/// tables the other is using (the first live CI run showed exactly that:
/// `The table 'conversation' does not exist`, and a schema-sync
/// transaction conflict). Held for a test's whole body.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The scratch database's address, or `None` when there is no credential to reach it with.
fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file =
        tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = DATABASE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

async fn client(config: &SurrealConfig) -> Surreal<Any> {
    typed::connect(config).await.expect("a connection")
}

async fn drive(config: &SurrealConfig, log: &std::path::Path, stop: Stop) -> tsukuyomi_core::Outcome {
    let store = TypedRunStore::new(client(config).await);
    let host = NoteToolHost::new(log);
    let spec = RunSpec {
        preamble: Some("Call `note` once, then answer.".to_string()),
        ..RunSpec::default()
    };
    let config = RunConfig::new(spec)
        .with_tools(&host.definitions().await.expect("the catalogue"))
        .expect("a run configuration");
    Driver::new(&OfflineModel, &host, &store)
        .drive(CONVERSATION, &config, PROMPT, stop)
        .await
        .expect("the drive")
}

async fn rows<T: SurrealValue>(db: &Surreal<Any>, query: &str) -> Vec<T> {
    db.query(query)
        .await
        .expect("the query is sent")
        .take(0)
        .expect("the rows")
}

#[tokio::test]
async fn a_turn_checkpointed_on_one_connection_finishes_on_another() {
    let _serial = SERIAL.lock().await;
    let Some(config) = address() else {
        println!("typed_runs: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    println!("typed_runs: {} on {NAMESPACE}/{DATABASE}", config.url);

    let db = client(&config).await;
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");

    let first = drive(&config, &log, Stop::AfterFirstToolBatch).await;
    assert!(first.response.is_none(), "the first half stops in flight");
    let runs: Vec<Run> = rows(&db, "SELECT * FROM run").await;
    assert_eq!(runs.len(), 1, "one run row while the turn is in flight");
    assert_eq!(runs[0].state, RunState::InFlight);
    assert!(runs[0].open.is_some() && runs[0].checkpoint.is_some());

    let second = drive(&config, &log, Stop::AtDone).await;
    assert!(second.resumed, "the second connection resumed the checkpoint");
    assert_eq!(second.tool_batches, 0, "and did not run the first half's tools again");
    assert_eq!(
        NoteToolHost::executions(&log).expect("the log"),
        1,
        "the tool ran once across both halves"
    );

    let runs: Vec<Run> = rows(&db, "SELECT * FROM run").await;
    assert_eq!(runs.len(), 1, "the resumed run is the same row");
    assert_eq!(runs[0].state, RunState::Done);
    assert!(runs[0].open.is_none(), "a done run no longer holds the conversation");
    assert!(runs[0].checkpoint.is_none(), "and no longer keeps a checkpoint");

    let conversations: Vec<Conversation> = rows(&db, "SELECT * FROM conversation").await;
    assert_eq!(conversations.len(), 1);
    let conversation = &conversations[0];
    assert_eq!(conversation.key, CONVERSATION);
    let entries: Vec<Entry> = rows(&db, "SELECT * FROM entry ORDER BY seq").await;
    assert!(!entries.is_empty(), "the turn is in the transcript");
    assert_eq!(conversation.entry_count, entries.len() as i64);
    assert_eq!(
        conversation.read_seq,
        entries.len() as i64,
        "the unread cursor moved with the turn's save"
    );
    for (seq, entry) in entries.iter().enumerate() {
        assert_eq!(entry.seq, seq as i64, "entries are numbered from 0 without gaps");
        assert_eq!(entry.run, runs[0].id, "each entry names the run that wrote it");
    }

    // The store hands back what it was given, and refuses to be given less.
    let store = TypedRunStore::new(client(&config).await);
    let stored = store.load(CONVERSATION).await.expect("the conversation");
    assert!(stored.run.is_none());
    assert_eq!(stored.messages.len(), entries.len());
    let shorter = &stored.messages[..stored.messages.len() - 1];
    let refused = store
        .save(CONVERSATION, TurnState::finished(shorter))
        .await
        .expect_err("a shorter history is a rewrite");
    assert!(refused.to_string().contains("append-only"), "{refused}");
    let unchanged: Vec<Entry> = rows(&db, "SELECT * FROM entry").await;
    assert_eq!(unchanged.len(), entries.len(), "and nothing was written");

}

/// The settle a refused model call lands with (2026-12-16): a run left in
/// flight, then saved failed, is `failed` with the refusal on its row — not
/// `done`, not still holding the conversation. The driver side of the pair
/// (a model's refusal settling exactly this way) is pinned in
/// `tsukuyomi-core`'s boundary tests; this pins what the row says.
#[tokio::test]
async fn a_failed_save_settles_the_run_failed_with_its_error() {
    let _serial = SERIAL.lock().await;
    let Some(config) = address() else {
        println!("typed_runs: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    let db = client(&config).await;
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");
    let first = drive(&config, &log, Stop::AfterFirstToolBatch).await;
    assert!(first.response.is_none(), "the first half stops in flight");

    let store = TypedRunStore::new(client(&config).await);
    let stored = store.load(CONVERSATION).await.expect("the conversation");
    assert!(stored.run.is_some(), "a checkpoint is in flight");
    store
        .save(
            CONVERSATION,
            TurnState::failed(
                &stored.messages,
                "the model failed: provider 400: media_url_origin_error",
            ),
        )
        .await
        .expect("the failed save");

    let runs: Vec<Run> = rows(&db, "SELECT * FROM run").await;
    assert_eq!(runs.len(), 1, "the settled run is the same row");
    assert_eq!(runs[0].state, RunState::Failed);
    assert!(
        runs[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("media_url_origin_error")),
        "the refusal is on the row: {:?}",
        runs[0].error
    );
    assert!(runs[0].open.is_none(), "a failed run no longer holds the conversation");
    assert!(runs[0].checkpoint.is_none(), "and no longer keeps a checkpoint");
    assert!(runs[0].ended_at.is_some(), "and says when it ended");

    let after = store.load(CONVERSATION).await.expect("the conversation");
    assert!(after.run.is_none(), "nothing is left in flight for the next turn");
}
