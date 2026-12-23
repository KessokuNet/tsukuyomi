//! Summary compaction against the live typed store: a turn that needs a
//! summary records one and continues from summary + recent entries, the
//! transcript stands whole, and a fresh store handle resumes from the
//! summary. Then the same over HTTP: `POST /v1/responses/compact` answers a
//! Responses-shaped result (never the old 501), the response is durable,
//! and the next turn continues from the summary.
//!
//! Prints `compaction: SKIPPED` without `SURREALDB_AUTH`; a skip is not a
//! pass. Writes only to the scratch namespace `tsukuyomi_typetest`,
//! database `summary_live`, which it removes and recreates.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use rig_core::completion::message::{AssistantContent, Text};
use rig_core::completion::{CompletionRequest, Message};
use rig_core::message::AssistantMessage;
use serde_json::{Value, json};
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::NoteToolHost;
use tsukuyomi::platforms::a2a::{card, router_memories};
use tsukuyomi::schema;
use tsukuyomi::wire::Wire;
use tsukuyomi_core::compact::SUMMARY_HEAD;
use tsukuyomi_core::{ContextBudget, Model, ModelReply, RunStore, TurnState};
use tsukuyomi_store::model::Summary as SummaryRow;
use tsukuyomi_store::{Memories, SurrealConfig, SurrealRunStore, TypedRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "summary_live";
const TIMEOUT: Duration = Duration::from_secs(30);
const SUMMARY_TEXT: &str = "SUMMARY: goal x, progress y";

/// Answers a summarization request with [`SUMMARY_TEXT`], every other request
/// with a plain answer, keeping what each turn was handed.
#[derive(Default)]
struct Scripted {
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl Model for Scripted {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        // rig's `preamble(..)` builder puts the system text first in the
        // history; there is no preamble field to read back.
        let preamble = request
            .chat_history
            .first()
            .map(|message| serde_json::to_string(&**message).unwrap_or_default())
            .unwrap_or_default();
        if preamble.contains("context summarization") {
            return Ok(ModelReply::text(SUMMARY_TEXT));
        }
        self.asked.lock().expect("a lock").push(
            request
                .chat_history
                .iter()
                .map(|message| serde_json::to_string(&**message).unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n"),
        );
        Ok(ModelReply::text("answered"))
    }
}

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
    config.database = DATABASE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// A long plain-text conversation, `EARLYMARKER` first, `RECENTMARKER` last.
fn long_transcript() -> Vec<Message> {
    let mut messages = Vec::new();
    for index in 0..10 {
        let marker = if index == 0 {
            "EARLYMARKER "
        } else if index == 9 {
            "RECENTMARKER "
        } else {
            ""
        };
        messages.push(Message::user(format!(
            "{marker}question {index} {}",
            "u".repeat(1_500)
        )));
        messages.push(Message::Assistant(AssistantMessage::new(vec![
            AssistantContent::Text(Text::new(format!("answer {index} {}", "a".repeat(1_500)))),
        ])));
    }
    messages
}

fn tight() -> ContextBudget {
    ContextBudget::new(4_000)
        .with_reserve(0)
        .with_keep_recent_tokens(800)
}

struct Served {
    base: String,
    model: Arc<Scripted>,
    _scratch: tempfile::TempDir,
}

async fn serve(config: &SurrealConfig) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let runs = TypedRunStore::new(typed::connect(config).await.expect("a connection"));
    let model = Arc::new(Scripted::default());
    let agent = Agent::new(
        model.clone(),
        Arc::new(NoteToolHost::new(scratch.path().join("tools.log"))),
        Arc::new(runs) as Arc<dyn RunStore>,
        RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue")
    .with_budget(tight());
    let hub = Arc::new(Hub::new(agent));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let base = format!("http://{}", socket.local_addr().expect("its address"));
    let memories = Memories::new(
        SurrealRunStore::new(config.clone()),
        Duration::from_secs(10),
    );
    let routes = router_memories(
        Arc::new(Wire::open(hub, "a2a")),
        card(&base, false),
        None,
        Some(memories),
    );
    tokio::spawn(async move { axum::serve(socket, routes).await });
    Served {
        base,
        model,
        _scratch: scratch,
    }
}

async fn call(served: &Served, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let client = reqwest::Client::new();
    let url = format!("{}{path}", served.base);
    let request = match method {
        "GET" => client.get(&url),
        _ => client.post(&url).json(&body.unwrap_or_else(|| json!({}))),
    };
    let response = tokio::time::timeout(TIMEOUT, request.send())
        .await
        .expect("the listener answers")
        .expect("a response");
    let status = response.status().as_u16();
    let text = response.text().await.unwrap_or_default();
    let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    (status, value)
}

#[tokio::test]
async fn summary_compaction_persists_and_compact_endpoint_no_longer_501s() {
    let Some(config) = address() else {
        println!("compaction: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    println!("compaction: {} on {NAMESPACE}/{DATABASE}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let whole = long_transcript();
    let seeded = TypedRunStore::new(typed::connect(&config).await.expect("a connection"));
    seeded
        .save("openai:conv_compactiontest", TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let served = serve(&config).await;
    let (status, compacted) = call(
        &served,
        "POST",
        "/v1/responses/compact",
        Some(json!({ "model": "tsukuyomi", "conversation": "conv_compactiontest" })),
    )
    .await;
    assert_eq!(status, 200, "{compacted}");
    assert_eq!(compacted["object"], "response");
    assert_eq!(compacted["status"], "completed");
    let item = &compacted["output"][0];
    assert_eq!(item["type"], "compaction", "{compacted}");
    assert_eq!(item["summary"], SUMMARY_TEXT);
    assert_eq!(item["from"], 0);
    assert!(item["through"].as_u64().unwrap() > 0, "{item}");
    assert!(item["tokens_after"].as_u64().unwrap() < item["tokens_before"].as_u64().unwrap());
    let compact_id = compacted["id"].as_str().expect("a resp id").to_string();

    // A fresh store handle resumes from the summary; the transcript is whole.
    let fresh = TypedRunStore::new(typed::connect(&config).await.expect("a connection"));
    let stored = fresh
        .load("openai:conv_compactiontest")
        .await
        .expect("the conversation");
    let summary = stored.summary.clone().expect("the summary persisted");
    assert_eq!(summary.text, SUMMARY_TEXT);
    assert_eq!(stored.messages, whole, "compaction lost or reordered nothing");
    let rows: Vec<SummaryRow> = db
        .query("SELECT * FROM summary")
        .await
        .expect("the query")
        .take(0)
        .expect("the rows");
    assert_eq!(rows.len(), 1, "one summary row: {rows:?}");
    assert_eq!(rows[0].through_seq, summary.through as i64);

    // The compact response is durable and continues the conversation.
    let (status, fetched) = call(&served, "GET", &format!("/v1/responses/{compact_id}"), None).await;
    assert_eq!(status, 200, "{fetched}");
    assert_eq!(fetched["output"][0]["type"], "compaction");

    let (status, turned) = call(
        &served,
        "POST",
        "/v1/responses",
        Some(json!({
            "model": "tsukuyomi",
            "previous_response_id": compact_id,
            "input": "and again"
        })),
    )
    .await;
    assert_eq!(status, 200, "{turned}");
    let asked = served.model.asked.lock().expect("a lock");
    let last = asked.last().expect("the turn was asked");
    assert!(last.contains(SUMMARY_HEAD), "the turn resumed from the summary");
    assert!(last.contains("RECENTMARKER"), "the recent tail stayed verbatim");
    assert!(!last.contains("EARLYMARKER"), "the summarized span was not sent");
    drop(asked);

    // And the transcript still holds every seeded message after the turn.
    let after = fresh
        .load("openai:conv_compactiontest")
        .await
        .expect("the conversation");
    assert_eq!(&after.messages[..whole.len()], &whole[..]);
    assert_eq!(after.summary, stored.summary);
}
