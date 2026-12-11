//! The memory tools against the live server: remember, recall across `memory` and a table the
//! bot made and indexed, forget, and `memory_sql`'s answer, on the real schema.
//!
//! Prints `memory: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tsukuyomi::memory::MemoryTools;
use tsukuyomi::schema;
use tsukuyomi_core::{ToolDef, ToolHost};
use tsukuyomi_store::{Memories, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "memory_tools";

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

/// No other tools: the memory's are the ones under test.
struct Nothing;

#[async_trait]
impl ToolHost for Nothing {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }
    async fn execute(&self, name: &str, _: &Value) -> tsukuyomi_core::Result<Value> {
        Err(tsukuyomi_core::Error::Tool(format!("no tool {name}")))
    }
}

async fn said(tools: &MemoryTools, name: &str, arguments: Value) -> String {
    match tools.execute(name, &arguments).await {
        Ok(Value::String(text)) => text,
        Ok(other) => other.to_string(),
        Err(error) => panic!("{name} failed: {error}"),
    }
}

#[tokio::test]
async fn a_fact_and_a_table_of_the_bots_own_are_recalled_together() {
    let Some(config) = address() else {
        println!("memory: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    println!("memory: {} on {NAMESPACE}/{DATABASE}", config.url);

    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let memories = Memories::new(SurrealRunStore::new(config), Duration::from_secs(10));
    let tools = MemoryTools::new(memories, Arc::new(Nothing));
    let names: Vec<String> = tools
        .definitions()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    assert_eq!(names, ["recall", "remember", "forget", "memory_sql"]);

    // A fact, about a person the database has not met yet.
    let kept = said(
        &tools,
        "remember",
        json!({
            "text": "Cappy deploys from the release branch, never from main.",
            "kind": "preference",
            "about": "discord:@254542844197470209"
        }),
    )
    .await;
    assert!(kept.starts_with("Kept as memory:"), "{kept}");
    let id = kept
        .trim_start_matches("Kept as ")
        .trim_end_matches('.')
        .to_string();
    let again = said(
        &tools,
        "remember",
        json!({ "text": "Cappy deploys from the release branch, never from main." }),
    )
    .await;
    assert_eq!(
        again,
        format!("Already kept as {id}; nothing was kept twice.")
    );

    // A table of the bot's own, made by writing to it and indexed so recall finds it.
    let made = said(
        &tools,
        "memory_sql",
        json!({
            "query": "CREATE host:mercury CONTENT { name: $name, text: $text }; \
                      DEFINE INDEX host_text ON host FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25;",
            "params": { "name": "mercury", "text": "The deploy host, rebooted on Fridays." }
        }),
    )
    .await;
    assert!(made.starts_with("[1] [{"), "{made}");
    assert!(!made.contains("ERR"), "{made}");

    let found = said(
        &tools,
        "recall",
        json!({ "query": "where do we deploy from?" }),
    )
    .await;
    assert!(found.contains(&id), "the fact: {found}");
    assert!(
        found.contains("host:mercury"),
        "the bot's own table: {found}"
    );

    let theirs = said(
        &tools,
        "recall",
        json!({ "query": "deploy", "about": "discord:@254542844197470209" }),
    )
    .await;
    assert!(
        theirs.contains(&id) && !theirs.contains("host:mercury"),
        "{theirs}"
    );
    let nobody = said(
        &tools,
        "recall",
        json!({ "query": "deploy", "about": "discord:@1" }),
    )
    .await;
    assert!(nobody.starts_with("Your memory has nothing"), "{nobody}");

    // A failing statement is said, and the ones around it still answer.
    let mixed = said(
        &tools,
        "memory_sql",
        json!({ "query": "RETURN 1; THROW 'no'; RETURN 2;" }),
    )
    .await;
    assert!(mixed.starts_with("[1] 1\n[2] ERR:"), "{mixed}");
    assert!(mixed.ends_with("[3] 2"), "{mixed}");

    assert_eq!(
        said(&tools, "forget", json!({ "id": id })).await,
        format!("Forgot {id}.")
    );
    let gone = said(&tools, "forget", json!({ "id": id })).await;
    assert!(gone.starts_with("There is no"), "{gone}");
    let after = said(&tools, "recall", json!({ "query": "release branch" })).await;
    assert!(!after.contains(&id), "{after}");
    let links = said(
        &tools,
        "memory_sql",
        json!({ "query": "SELECT * FROM about;" }),
    )
    .await;
    assert_eq!(links, "[]", "the fact's links went with it");
}
