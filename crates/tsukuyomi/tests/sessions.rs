//! The OpenAI session surface against the live store: create a conversation,
//! run a Responses turn in it, restart the listener over the same store, and
//! resolve `previous_response_id`, the response, and the conversation's
//! items through their rows. Prints `sessions: SKIPPED` without
//! `SURREALDB_AUTH`; a skip is not a pass.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::Hub;
use tsukuyomi::offline::{NoteToolHost, OfflineModel};
use tsukuyomi::platforms::a2a::{card, router_memories};
use tsukuyomi::schema;
use tsukuyomi::wire::Wire;
use tsukuyomi_core::FileRunStore;
use tsukuyomi_store::{Memories, SurrealConfig, SurrealRunStore, typed};
use rig_agent::run::RunSpec;

const NAMESPACE: &str = "tsukuyomi_typetest";
const TIMEOUT: Duration = Duration::from_secs(30);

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

struct Served {
    base: String,
    _scratch: tempfile::TempDir,
}

async fn serve(memories: Memories) -> Served {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let runs = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let agent = Agent::new(
        Arc::new(OfflineModel),
        Arc::new(NoteToolHost::new(scratch.path().join("tools.log"))),
        runs,
        RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue");
    let hub = Arc::new(Hub::new(agent));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let base = format!("http://{}", socket.local_addr().expect("its address"));
    let routes = router_memories(
        Arc::new(Wire::open(hub, "a2a")),
        card(&base, false),
        None,
        Some(memories.clone()),
    );
    tokio::spawn(async move { axum::serve(socket, routes).await });
    Served {
        base,
        _scratch: scratch,
    }
}

async fn call(served: &Served, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let client = reqwest::Client::new();
    let url = format!("{}{path}", served.base);
    let request = match method {
        "GET" => client.get(&url),
        "DELETE" => client.delete(&url),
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
async fn a_conversation_and_its_responses_survive_a_listener_restart() {
    let Some(mut config) = address() else {
        println!("sessions: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    config.database = "sessions_live".to_string();
    println!("sessions: {} on {NAMESPACE}/sessions_live", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query("REMOVE DATABASE IF EXISTS sessions_live;")
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, "sessions_live").await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    let memories = Memories::new(
        SurrealRunStore::new(config),
        Duration::from_secs(10),
    );

    let first = serve(memories.clone()).await;
    let (status, created) = call(&first, "POST", "/v1/conversations", Some(json!({ "metadata": { "title": "proof" } }))).await;
    assert_eq!(status, 200, "{created}");
    let conversation = created["id"].as_str().expect("a conv id").to_string();
    assert!(conversation.starts_with("conv_"), "{conversation}");
    assert_eq!(created["metadata"]["title"], "proof");

    let (status, turn) = call(
        &first,
        "POST",
        "/v1/responses",
        Some(json!({
            "model": "tsukuyomi",
            "conversation": conversation,
            "input": "say hello"
        })),
    )
    .await;
    assert_eq!(status, 200, "{turn}");
    let response_id = turn["id"].as_str().expect("a resp id").to_string();
    assert!(response_id.starts_with("resp_"), "{response_id}");
    assert_eq!(turn["status"], "completed", "{turn}");

    // A new listener over the same store: memory is empty, rows remain.
    let second = serve(memories.clone()).await;
    let (status, fetched) = call(&second, "GET", &format!("/v1/responses/{response_id}"), None).await;
    assert_eq!(status, 200, "{fetched}");
    assert_eq!(fetched["id"], response_id);
    assert_eq!(fetched["conversation"]["id"], conversation);

    // previous_response_id resolves through the row to the same conversation.
    let (status, continued) = call(
        &second,
        "POST",
        "/v1/responses",
        Some(json!({
            "model": "tsukuyomi",
            "previous_response_id": response_id,
            "input": "and again"
        })),
    )
    .await;
    assert_eq!(status, 200, "{continued}");
    assert_eq!(continued["status"], "completed", "{continued}");

    let (status, items) = call(&second, "GET", &format!("/v1/conversations/{conversation}/items"), None).await;
    assert_eq!(status, 200, "{items}");
    let data = items["data"].as_array().expect("items");
    assert!(!data.is_empty(), "the conversation's items stand: {items}");

    // Compact is a manual trigger, so it is forced: even this short
    // conversation is summarized rather than refusing for fitting the kept
    // tail, and the response carries the compaction item.
    let (status, compact) = call(&second, "POST", "/v1/responses/compact", Some(json!({
        "model": "tsukuyomi",
        "conversation": conversation,
    }))).await;
    assert_eq!(status, 200, "{compact}");
    assert_eq!(compact["status"], "completed", "{compact}");
    assert_eq!(compact["output"][0]["type"], "compaction", "{compact}");

    let (status, deleted) = call(&second, "DELETE", &format!("/v1/responses/{response_id}"), None).await;
    assert_eq!(status, 200, "{deleted}");
    let (status, _) = call(&second, "GET", &format!("/v1/responses/{response_id}"), None).await;
    assert_eq!(status, 404);
}
