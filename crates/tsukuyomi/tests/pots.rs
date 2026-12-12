//! The kept edges, against the live server: what 0012 preserves is readable, an edge with no
//! `at` is not hidden by one that has it, and an `at` that is not a datetime is an error rather
//! than a row that looks timeless.
//!
//! Prints `pots: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use tsukuyomi::schema;
use tsukuyomi_store::{KeptEdges, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "pots_edges";
/// A database of its own for the damaged-row test: the two tests run in parallel and each removes
/// its database first.
const DAMAGED: &str = "pots_edges_damaged";
/// And one for a row whose `at` is not a string at all.
const WRONG_TYPE: &str = "pots_edges_wrong_type";

fn address(database: &str) -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file = tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = database.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// An empty database with the schema, or `None` when there is no server configured.
async fn scratch(database: &str) -> Option<SurrealConfig> {
    let config = address(database)?;
    println!("pots: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(config)
}

#[tokio::test]
async fn the_kept_edges_are_readable_and_an_edge_without_a_time_is_not_hidden() {
    let Some(config) = scratch(DATABASE).await else {
        println!("pots: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };

    let store = SurrealRunStore::new(config);
    // Two edges as the import writes them: the source's strings, one with a time and one without.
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

#[tokio::test]
async fn an_edge_with_a_damaged_at_is_an_error_naming_it_not_a_silent_no_time() {
    let Some(config) = scratch(DAMAGED).await else {
        println!("pots: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };

    let store = SurrealRunStore::new(config);
    // `pots_about` is schemaless on purpose (0012), so a string that is not a datetime is a row
    // the database will happily keep — which is exactly the row a reader must not smooth over.
    store
        .execute(
            "CREATE pots_about:good SET in = 'journal:1', out = 'task_ref:2';\n\
             CREATE pots_about:bad SET in = 'journal:3', out = 'host:4', at = 'not-a-datetime';",
        )
        .await
        .expect("two edges");

    let kept = KeptEdges::new(store.clone());
    let error = kept
        .journal_edges(10)
        .await
        .expect_err("a damaged at is an error, not a row with no time");
    let text = format!("{error}");
    assert!(
        text.contains("pots_about:bad"),
        "the error names the edge: {text}"
    );
    assert!(
        text.contains("not a datetime"),
        "and says what is wrong with it: {text}"
    );
}

/// `at` is written by the source as a datetime or not at all. A number where a time belongs is damage,
/// and it must be named rather than read as a row that has no time.
#[tokio::test]
async fn an_edge_whose_at_is_not_even_a_string_is_an_error_naming_it() {
    let Some(config) = scratch(WRONG_TYPE).await else {
        println!("pots: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };

    let store = SurrealRunStore::new(config);
    // 0012 makes `pots_about` schemaless, so the database keeps a numeric `at` — which is exactly
    // what this reader must refuse to smooth over.
    store
        .execute(
            "CREATE pots_about:good SET in = 'journal:1', out = 'task_ref:2';\n\
             CREATE pots_about:number SET in = 'journal:3', out = 'host:4', at = 1234;",
        )
        .await
        .expect("two edges");

    let kept = KeptEdges::new(store.clone());
    let error = kept
        .journal_edges(10)
        .await
        .expect_err("a numeric at is an error, not a row with no time");
    let text = format!("{error}");
    assert!(
        text.contains("pots_about:number"),
        "the error names the edge: {text}"
    );
    assert!(
        text.contains("not a string"),
        "and says the value has the wrong type: {text}"
    );
}

