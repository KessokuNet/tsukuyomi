//! Declined arrivals held as rows, against the live store: held by one
//! handle, read back by another (the restart), released by the turn that
//! consumed them. Prints `arrival: SKIPPED` without `SURREALDB_AUTH`; a
//! skip is not a pass.

use tsukuyomi::schema;
use tsukuyomi_store::typed;
use tsukuyomi_store::{Held, Memories, Received, SurrealConfig, SurrealRunStore};

const NAMESPACE: &str = "tsukuyomi_typetest";
const CTX: &str = "discord:#arrival";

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

async fn live(database: &str) -> Option<Memories> {
    let Some(mut config) = address() else {
        println!("arrival: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("arrival: {} on {NAMESPACE}/{database}", config.url);
    // Tests in this binary run in parallel on a fresh server: two handles
    // selecting/creating databases in the one namespace at once can meet a
    // transaction conflict on the catalog. The setup is idempotent, so a
    // bounded retry is the honest answer, not a shared lock between tests.
    let mut attempt = 0;
    let db = loop {
        attempt += 1;
        match typed::connect(&config).await {
            Ok(db) => break db,
            Err(error) if attempt < 12 => {
                eprintln!("arrival connect attempt {attempt} for {database}: {error}; retrying");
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
    Some(Memories::new(
        SurrealRunStore::new(config),
        std::time::Duration::from_secs(10),
    ))
}

#[tokio::test]
async fn a_declined_arrival_survives_a_new_handle_and_releases() {
    let Some(before) = live("arrival_hold").await else {
        return;
    };
    let held = vec![
        Held::new(
            Some("message-1".to_string()),
            Some("discord:@42".to_string()),
            "is the deploy done?".to_string(),
            false,
        ),
        Held::new(None, None, "no platform id here".to_string(), false),
    ];
    before
        .hold_arrivals(CTX, &held, 50)
        .await
        .expect("held");
    // A redelivery upserts the durable pair, never duplicates it.
    before
        .hold_arrivals(CTX, &held[..1], 50)
        .await
        .expect("re-held");

    // A fresh handle is a restarted process: it finds both, oldest first.
    let restart = live_handle(&before).await;
    let rows = restart
        .held_arrivals(CTX)
        .await
        .expect("held arrivals read back");
    assert_eq!(rows.len(), 2, "two rows, no duplicate: {rows:?}");
    // Both rows were held in one statement at one instant, so their order
    // tie-breaks on id; what matters is both are found, correctly dressed.
    let named = rows
        .iter()
        .find(|row| row.text == "is the deploy done?")
        .expect("the named arrival");
    assert_eq!(named.message_id.as_deref(), Some("message-1"));
    assert_eq!(named.person.as_deref(), Some("discord:@42"));
    assert!(rows.iter().any(|row| row.text == "no platform id here"));

    // The turn that read them releases them; nothing stands.
    let keys: Vec<serde_json::Value> = rows
        .iter()
        .filter_map(|row| row.key.clone())
        .collect();
    assert_eq!(keys.len(), 2, "every row names its key: {rows:?}");
    restart.release_arrivals(&keys).await.expect("released");
    assert!(
        restart.held_arrivals(CTX).await.expect("read").is_empty(),
        "released rows are gone"
    );
}

/// The cap prunes oldest first within one statement: hold three with
/// keep=2, the earliest is gone and the newest two stand, in order.
#[tokio::test]
async fn holding_past_the_cap_prunes_the_oldest() {
    let Some(store) = live("arrival_prune").await else {
        return;
    };
    let one = |id: &str, text: &str| {
        Held::new(
            Some(id.to_string()),
            None,
            text.to_string(),
            false,
        )
    };
    // All three in one statement, one after another: the prune must keep
    // the newest two by arrival order, never an id tie-break. Each row's
    // `at` is strictly increasing by batch position, so no sleep is
    // needed to separate them.
    store
        .hold_arrivals(
            CTX,
            &[one("m1", "first"), one("m2", "second"), one("m3", "third")],
            2,
        )
        .await
        .expect("held past the cap");
    let rows = store.held_arrivals(CTX).await.expect("read back");
    let texts: Vec<&str> = rows.iter().map(|row| row.text.as_str()).collect();
    assert_eq!(texts.len(), 2, "the cap holds: {texts:?}");
    assert_eq!(texts, ["second", "third"], "oldest first, newest kept: {texts:?}");
    assert!(!texts.contains(&"first"), "the oldest was pruned: {texts:?}");
}

/// The backfill cursor behind a restart: a `failed` ingress row never
/// sets it (the restart retries that arrival), and re-recording the
/// arrival — the retry itself — resets the row to `received` and advances
/// the cursor to it. Skipped without `SURREALDB_AUTH`, like every test
/// here.
#[tokio::test]
async fn a_failed_ingress_row_stays_behind_the_backfill_cursor_until_rerecorded() {
    let Some(store) = live("arrival_cursor").await else {
        return;
    };
    let context = "discord:#cursor";
    let arrival = |id: &str, text: &str| Received::new(Some(id.to_string()), None, text.to_string(), true);
    let settled = store
        .record_ingress(context, &arrival("100", "earlier"))
        .await
        .expect("recorded");
    store
        .settle_ingress(&[settled.key.clone().expect("a key")], "settled")
        .await
        .expect("settled");
    let failed = store
        .record_ingress(context, &arrival("101", "later"))
        .await
        .expect("recorded");
    store
        .settle_ingress(&[failed.key.clone().expect("a key")], "failed")
        .await
        .expect("settled failed");

    let rows = store.newest_arrivals("discord:").await.expect("read");
    assert_eq!(
        rows.iter()
            .find(|(ctx, _)| ctx == context)
            .map(|(_, id)| id.as_str()),
        Some("100"),
        "a failed row stays behind the cursor: {rows:?}"
    );

    store
        .record_ingress(context, &arrival("101", "later"))
        .await
        .expect("re-recorded");
    let rows = store.newest_arrivals("discord:").await.expect("read");
    assert_eq!(
        rows.iter()
            .find(|(ctx, _)| ctx == context)
            .map(|(_, id)| id.as_str()),
        Some("101"),
        "the retry resets the row to received and the cursor advances: {rows:?}"
    );
}

/// The same store behind a new handle: same config, new connection-less
/// wrapper — the restart the hold exists for.
async fn live_handle(before: &Memories) -> Memories {
    let _ = before;
    let mut config = address().expect("the store");
    config.database = "arrival_hold".to_string();
    Memories::new(
        SurrealRunStore::new(config),
        std::time::Duration::from_secs(10),
    )
}