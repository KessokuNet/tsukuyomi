//! The kept pots edges, against the live server: what 0012 preserves is readable, and an edge
//! with no `at` is not hidden by one that has it.
//!
//! Prints `pots: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use tsukuyomi::schema;
use tsukuyomi_store::{KeptEdges, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "pots_edges";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file = tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = DATABASE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

#[tokio::test]
async fn the_kept_edges_are_readable_and_an_edge_without_a_time_is_not_hidden() {
    let Some(mut config) = address() else {
        println!("pots: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    config.database = DATABASE.to_string();
    println!("pots: {} on {NAMESPACE}/{DATABASE}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let store = SurrealRunStore::new(config);
    // Two edges as the import writes them: pots' strings, one with a time and one without.
    store
        .execute(
            "CREATE pots_about:one SET in = 'journal:1', out = 'task_ref:2', \
             at = '2026-12-10T00:00:00Z';\n\
             CREATE pots_about:two SET in = 'journal:3', out = 'host:4';",
        )
        .await
        .expect("two edges");

    let kept = KeptEdges::new(store.clone());
    assert_eq!(kept.journal_edge_count().await.expect("a count"), 2);
    let edges = kept.journal_edges(10).await.expect("a read");
    assert_eq!(edges.len(), 2, "{edges:?}");
    assert_eq!(edges[0].from, "journal:1");
    assert_eq!(edges[0].to, "task_ref:2");
    assert!(edges[0].at.is_some(), "the one with a time keeps it");
    assert_eq!(edges[1].line(), "journal:3 -> host:4");
    assert_eq!(edges[1].at, None, "and the one without is still read");
}
