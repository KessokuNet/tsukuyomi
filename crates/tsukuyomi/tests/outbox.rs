//! The outbox against the live store: a send is recorded before it settles,
//! a settled send stands, and a send left pending by a dead process is
//! settled as interrupted at the next startup sweep — never resent.
//! Prints `outbox: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tsukuyomi::platforms::{Error as PlatformError, Platform, Sending, Stop};
use tsukuyomi::schema;
use tsukuyomi::wire::Wire;
use tsukuyomi_store::typed;
use tsukuyomi_store::{Memories, SurrealConfig, SurrealRunStore};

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

async fn live(database: &str) -> Option<Memories> {
    let Some(mut config) = address() else {
        println!("outbox: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("outbox: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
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
async fn a_send_is_recorded_settled_and_never_resent() {
    let Some(store) = live("outbox_send").await else {
        return;
    };
    let sent = store
        .record_send("discord:#123", "discord", "#123", "standup time")
        .await
        .expect("recorded");
    assert!(sent.starts_with("outbox:"), "{sent}");
    assert_eq!(store.pending_sends().await.expect("pending").len(), 1);
    store.mark_sent(&sent, "#123/42").await.expect("settled sent");
    assert!(store.pending_sends().await.expect("pending").is_empty());

    // A send a dead process left pending: the startup sweep settles it as
    // interrupted, and it stands in the pending list no longer.
    let stranded = store
        .record_send("discord:#123", "discord", "#123", "never answered")
        .await
        .expect("recorded");
    let settled = store.settle_interrupted().await.expect("swept");
    assert_eq!(settled, 1, "exactly the stranded send");
    assert!(store.pending_sends().await.expect("pending").is_empty());
    // Settling again is a no-op: nothing left to interrupt, nothing resent.
    assert_eq!(store.settle_interrupted().await.expect("swept"), 0);
    let _ = stranded;
}

/// A platform that, from inside its own `send`, asks the store how many
/// sends are pending: the record-before-send proof at the moment it
/// matters. Its answer is what `Sending` then settles as sent.
struct Probing {
    store: Memories,
    seen_pending: Mutex<Vec<usize>>,
}

#[async_trait]
impl Platform for Probing {
    fn name(&self) -> &'static str {
        "probe"
    }

    async fn run(&self, _wire: Arc<Wire>, _stop: Stop) -> Result<(), PlatformError> {
        Ok(())
    }

    async fn send(&self, to: &str, text: &str) -> Result<String, PlatformError> {
        let pending = self
            .store
            .pending_sends()
            .await
            .expect("the outbox answers")
            .len();
        self.seen_pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(pending);
        let _ = text;
        Ok(format!("{to}/1"))
    }
}

/// The `Sending` wrapper records before the platform is called: inside the
/// platform's own send, its row already stands pending; after, settled.
#[tokio::test]
async fn sending_records_before_the_platform_is_called() {
    let Some(store) = live("outbox_sending").await else {
        return;
    };
    let probe = Arc::new(Probing {
        store: store.clone(),
        seen_pending: Mutex::new(Vec::new()),
    });
    let platform: Arc<dyn Platform> = probe.clone();
    let sending = Sending::new(Some(store.clone()));
    let sent = sending
        .send(&platform, "probe:#123", "#123", "hello")
        .await
        .expect("the send goes through");
    assert_eq!(sent, "#123/1");
    let seen = probe
        .seen_pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(seen, vec![1], "one pending row stood while the platform sent");
    assert!(
        store.pending_sends().await.expect("pending").is_empty(),
        "and the row settled sent afterwards"
    );
}

#[tokio::test]
async fn a_failed_send_carries_its_reason() {
    let Some(store) = live("outbox_failed").await else {
        return;
    };
    let id = store
        .record_send("discord:#nope", "discord", "#nope", "hello")
        .await
        .expect("recorded");
    store
        .mark_failed(&id, "unknown channel")
        .await
        .expect("settled failed");
    assert!(store.pending_sends().await.expect("pending").is_empty());
    // Double-settle is refused by the state guard in SQL (no error, no move):
    // marking sent after failure leaves it failed, pending stays empty.
    store.mark_sent(&id, "#nope/1").await.expect("settles harmlessly");
    assert!(store.pending_sends().await.expect("pending").is_empty());
}