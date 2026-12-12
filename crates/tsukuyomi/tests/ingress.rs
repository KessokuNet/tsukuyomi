//! The ingress bus against the live store and bus: a published arrival is
//! recorded before it is acked, a settled row's redelivery acks with no
//! second hand-over, and a failed turn's row is nacked and redelivered
//! deduped by its key. Prints `ingress: SKIPPED` without `SURREALDB_AUTH`;
//! a skip is not a pass.
//!
//! One durable consumer per bot is the deployment contract, so these run
//! one at a time behind [`SERIAL`] — parallel consumers would fetch and
//! drop each other's arrivals.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::oneshot;
use tsukuyomi::channels::{Answer, Arrival, ContextId, Inbox, Reply, Watch};
use tsukuyomi::ingress::{Bus, Envelope};
use tsukuyomi::schema;
use tsukuyomi_store::typed;
use tsukuyomi_store::{Memories, SurrealConfig, SurrealRunStore};

const NAMESPACE: &str = "tsukuyomi_typetest";
const CTX: &str = "discord:#ingress";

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
    config.namespace = NAMESPACE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

fn bus_url() -> String {
    tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .bus_url()
}

/// A bus on the shared stream with this test's own consumer, delivering
/// from `Last`: tests share one server and one stream (subjects cannot
/// overlap across streams) but never a consumer (a parked unacked message
/// on a shared consumer would block every later fetch behind
/// `max_ack_pending: 1`), and never replay each other's history.
async fn live_bus(name: &str, memories: Memories) -> Arc<Bus> {
    // Clear prior runs' arrivals first: the stream persists on the server
    // across gate runs, and a fresh consumer (even from `Last`) would
    // otherwise replay undelivered messages from earlier tests.
    let scratch = Bus::connect_named(
        &bus_url(),
        memories.clone(),
        tsukuyomi::ingress::STREAM,
        "tsukuyomi-ingress-scratch",
    )
    .await
    .expect("scratch bus");
    let _ = scratch.reset_for_test(tsukuyomi::ingress::STREAM).await;
    Arc::new(
        Bus::connect_named(
            &bus_url(),
            memories,
            tsukuyomi::ingress::STREAM,
            &format!("tsukuyomi-ingress-{name}"),
        )
        .await
        .expect("the bus")
        .with_deliver_last(),
    )
}

async fn live_memories(database: &str) -> Option<Memories> {
    let Some(mut config) = address() else {
        println!("ingress: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("ingress: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Memories::new(
        SurrealRunStore::new(config),
        Duration::from_secs(10),
    ))
}

/// An inbox that hands back a slot the test settles by hand: `answer` is
/// what the turn says (empty = declined), and `fail` drops the slot's
/// sender into an Err instead. Every ask is recorded.
#[derive(Default)]
struct Script {
    asked: Mutex<Vec<(ContextId, String)>>,
    /// (answer text, or Err(reason)) to settle the next ask with.
    next: Mutex<Option<Result<String, String>>>,
    /// Senders parked by ask(), settled by the test when it chooses.
    parked: Mutex<Vec<oneshot::Sender<Reply>>>,
}

impl Script {
    fn answer_with(&self, text: &str) {
        *self.next.lock().unwrap() = Some(Ok(text.to_string()));
    }
    fn fail_with(&self, reason: &str) {
        *self.next.lock().unwrap() = Some(Err(reason.to_string()));
    }
    fn settle_parked(&self) {
        let outcome = self.next.lock().unwrap().take().expect("a scripted outcome");
        for parked in self.parked.lock().unwrap().drain(..) {
            match &outcome {
                Ok(text) => {
                    let _ = parked.send(Ok(Arc::new(Answer {
                        message_id: "test-turn".to_string(),
                        text: text.clone(),
                    })));
                }
                Err(reason) => {
                    let _ = parked.send(Err(Arc::from(reason.as_str())));
                }
            }
        }
    }
    fn asked(&self) -> Vec<(ContextId, String)> {
        self.asked.lock().unwrap().clone()
    }
}

#[async_trait]
impl Inbox for Script {
    async fn ask(
        &self,
        context: ContextId,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        self.asked
            .lock()
            .unwrap()
            .push((context, arrival.text.clone()));
        // Park until the test settles: the consumer must stay unacked
        // meanwhile, which is exactly what the test asserts.
        let (tx, rx) = oneshot::channel();
        self.parked.lock().unwrap().push(tx);
        Ok(rx)
    }

    async fn watch(
        &self,
        _context: ContextId,
        _arrival: Arrival,
    ) -> Result<Watch, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "ingress test".to_string(),
        })
    }

    async fn follow(
        &self,
        _context: ContextId,
        _message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed {
            context: "ingress test".to_string(),
        })
    }
}

fn envelope(message_id: &str, text: &str) -> Envelope {
    Envelope {
        context: CTX.to_string(),
        message_id: Some(message_id.to_string()),
        person: Some("discord:@42".to_string()),
        text: text.to_string(),
        addressed: true,
    }
}

async fn row_state(memories: &Memories, message_id: &str) -> Option<String> {
    memories
        .ingress_row(CTX, message_id)
        .await
        .expect("probe read")
        .map(|row| row.state)
}

async fn wait_for<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if check().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_published_arrival_is_recorded_before_ack_and_settled_after_its_turn() {
    let _serial = SERIAL.lock().await;
    let Some(memories) = live_memories("ingress_main").await else {
        return;
    };
    let bus = live_bus("main", memories.clone()).await;
    let hub = Arc::new(Script::default());
    hub.answer_with("the deploy is done");
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let bus = Arc::clone(&bus);
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        async move { bus.run(hub, stop).await }
    });

    bus.publish(&envelope("m1", "is the deploy done?"))
        .await
        .expect("published");

    // Recorded before anything is acked: the row stands `received` while
    // the turn is still parked, and the hub has the ask.
    wait_for("the arrival to be handed over", || async {
        !hub.asked().is_empty()
    })
    .await;
    assert_eq!(
        hub.asked(),
        vec![(ContextId::from(CTX), "is the deploy done?".to_string())]
    );
    assert_eq!(
        row_state(&memories, "m1").await.as_deref(),
        Some("received"),
        "recorded, not yet settled: the ack waits for the turn"
    );

    hub.settle_parked();
    wait_for("the row to settle", || async {
        row_state(&memories, "m1").await.as_deref() == Some("settled")
    })
    .await;

    let _ = stop_tx.send(true);
    let _ = consumer.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_turns_row_is_failed_and_its_redelivery_retries_once() {
    let _serial = SERIAL.lock().await;
    let Some(memories) = live_memories("ingress_fail").await else {
        return;
    };
    let bus = live_bus("fail", memories.clone()).await;
    let hub = Arc::new(Script::default());
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let bus = Arc::clone(&bus);
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        async move { bus.run(hub, stop).await }
    });

    hub.fail_with("the model 500'd");
    bus.publish(&envelope("m2", "deploy please"))
        .await
        .expect("published");
    wait_for("the failed hand-over", || async { !hub.asked().is_empty() }).await;
    hub.settle_parked();
    wait_for("the row to stand failed", || async {
        row_state(&memories, "m2").await.as_deref() == Some("failed")
    })
    .await;

    // The nak redelivers: the same key is re-recorded (received again) and
    // handed over a second time — one row, two hand-overs, no duplicate.
    hub.answer_with("done this time");
    wait_for("the redelivery hand-over", || async {
        hub.asked().len() >= 2
    })
    .await;
    assert_eq!(hub.asked().len(), 2, "exactly one retry hand-over: {:?}", hub.asked());
    hub.settle_parked();
    wait_for("the retry to settle", || async {
        row_state(&memories, "m2").await.as_deref() == Some("settled")
    })
    .await;

    let _ = stop_tx.send(true);
    let _ = consumer.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_settled_rows_redelivery_acks_with_no_second_hand_over() {
    let _serial = SERIAL.lock().await;
    let Some(memories) = live_memories("ingress_settled").await else {
        return;
    };
    let bus = live_bus("settled", memories.clone()).await;
    let hub = Arc::new(Script::default());
    hub.answer_with("already answered");
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let bus = Arc::clone(&bus);
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        async move { bus.run(hub, stop).await }
    });

    bus.publish(&envelope("m3", "first time")).await.expect("published");
    wait_for("the first hand-over", || async { !hub.asked().is_empty() }).await;
    hub.settle_parked();
    wait_for("the row to settle", || async {
        row_state(&memories, "m3").await.as_deref() == Some("settled")
    })
    .await;
    assert_eq!(hub.asked().len(), 1);

    // A second publish of the same platform id (outside JetStream's dedupe
    // window, or a platform retry): the settled row acks it silently.
    bus.publish(&envelope("m3", "first time")).await.expect("republished");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        hub.asked().len(),
        1,
        "a settled redelivery starts no second turn: {:?}",
        hub.asked()
    );

    let _ = stop_tx.send(true);
    let _ = consumer.await;
}


/// A `Turns` stub behind a real hub: answers every batch with the same
/// text, counting turns so a second hand-over would show.
struct Echo {
    turns: Mutex<usize>,
}

impl tsukuyomi::channels::Turns for Echo {
    fn turn(
        &self,
        _context: &ContextId,
        _arrivals: &[Arrival],
        _watchers: &tsukuyomi::channels::Watchers,
        _steer: &tsukuyomi::channels::Steer,
    ) -> impl std::future::Future<Output = Result<String, tsukuyomi::channels::TurnError>> + Send
    {
        async move {
            *self.turns.lock().unwrap() += 1;
            Ok("answered by the consumer's turn".to_string())
        }
    }
}

/// The wire-with-bus path end to end (`Wire::answer` → publish → consumer
/// records → sole hand-over → follow resolves): the send is answered by
/// the consumer's turn, exactly once. Follow-before-publish is what
/// keeps this from racing: a follow registered after the turn settled
/// would wait on a turn that never comes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bus_wires_send_is_answered_by_the_consumers_turn() {
    let _serial = SERIAL.lock().await;
    let Some(memories) = live_memories("ingress_wire").await else {
        return;
    };
    let bus = live_bus("wire", memories.clone()).await;
    let echo = Arc::new(Echo {
        turns: Mutex::new(0),
    });
    let hub = {
        struct Wrap(std::sync::Arc<Echo>);
        // Hub owns its Turns by value; wrap the shared stub.
        impl tsukuyomi::channels::Turns for Wrap {
            fn turn(
                &self,
                context: &ContextId,
                arrivals: &[Arrival],
                watchers: &tsukuyomi::channels::Watchers,
                steer: &tsukuyomi::channels::Steer,
            ) -> impl std::future::Future<Output = Result<String, tsukuyomi::channels::TurnError>> + Send {
                self.0.turn(context, arrivals, watchers, steer)
            }
        }
        Arc::new(tsukuyomi::channels::Hub::new(Wrap(Arc::clone(&echo))))
    };
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let bus = Arc::clone(&bus);
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        async move { bus.run(hub, stop).await }
    });
    let wire = tsukuyomi::wire::Wire::trusted(
        Arc::clone(&hub) as Arc<dyn Inbox>,
        "discord",
    )
    .with_bus(bus);
    let request = tsukuyomi::platforms::request(
        "#ingress",
        "discord:@42",
        "is the deploy done?",
    );
    let params = a2a_server::ServiceParams::new();
    use a2a_server::RequestHandler as _;
    let answered = tokio::time::timeout(
        Duration::from_secs(20),
        wire.send_message(&params, request),
    )
    .await
    .expect("the send resolves (follow-before-publish: no hang)")
    .expect("the send answers");
    match answered {
        a2a::SendMessageResponse::Message(message) => {
            assert_eq!(
                message.text(),
                Some("answered by the consumer's turn"),
                "the consumer's turn answered the wire's send"
            );
        }
        other => panic!("expected a Message answer, got {other:?}"),
    }
    assert_eq!(
        *echo.turns.lock().unwrap(),
        1,
        "one hand-over, one turn: the wire followed, it did not also ask"
    );
    // The row the consumer wrote for this send, settled by its turn.
    // The wire namespaced the id as `discord:<message id>`; the envelope
    // context is the wire context `discord:#ingress`.
    wait_for("the ingress row to settle", || async {
        let rows = memories
            .sql(
                "SELECT state FROM ingress WHERE context = $c ORDER BY at DESC LIMIT 1;",
                &[("c".into(), serde_json::json!(CTX))],
            )
            .await;
        match rows {
            Ok(answers) => answers
                .last()
                .and_then(|answer| answer.result.as_array())
                .and_then(|rows| rows.first())
                .and_then(|row| row.get("state"))
                .and_then(serde_json::Value::as_str)
                == Some("settled"),
            Err(_) => false,
        }
    })
    .await;
    let _ = stop_tx.send(true);
    let _ = consumer.await;
    hub.shutdown().await;
}

/// A repeat send of an already-answered id through a bus wire resolves
/// from the settled row / answered cache — it must not hang waiting for
/// a hand-over a settled row never makes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_send_of_a_settled_id_resolves_without_a_second_turn() {
    let _serial = SERIAL.lock().await;
    let Some(memories) = live_memories("ingress_repeat").await else {
        return;
    };
    let bus = live_bus("repeat", memories.clone()).await;
    let echo = Arc::new(Echo {
        turns: Mutex::new(0),
    });
    let hub = {
        struct Wrap(std::sync::Arc<Echo>);
        impl tsukuyomi::channels::Turns for Wrap {
            fn turn(
                &self,
                context: &ContextId,
                arrivals: &[Arrival],
                watchers: &tsukuyomi::channels::Watchers,
                steer: &tsukuyomi::channels::Steer,
            ) -> impl std::future::Future<Output = Result<String, tsukuyomi::channels::TurnError>> + Send {
                self.0.turn(context, arrivals, watchers, steer)
            }
        }
        Arc::new(tsukuyomi::channels::Hub::new(Wrap(Arc::clone(&echo))))
    };
    let (stop_tx, stop) = tokio::sync::watch::channel(false);
    let consumer = tokio::spawn({
        let bus = Arc::clone(&bus);
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        async move { bus.run(hub, stop).await }
    });
    let wire = tsukuyomi::wire::Wire::trusted(
        Arc::clone(&hub) as Arc<dyn Inbox>,
        "discord",
    )
    .with_bus(bus);
    let params = a2a_server::ServiceParams::new();
    use a2a_server::RequestHandler as _;
    let mut request = tsukuyomi::platforms::request("#ingress", "discord:@42", "same question");
    // Pin the platform id: both sends carry it, as a gateway retry would.
    request.message.message_id = "repeat-1".to_string();
    let first = tokio::time::timeout(Duration::from_secs(20), wire.send_message(&params, request.clone()))
        .await
        .expect("first send resolves")
        .expect("first send answers");
    match first {
        a2a::SendMessageResponse::Message(message) => {
            assert_eq!(message.text(), Some("answered by the consumer's turn"));
        }
        other => panic!("expected a Message, got {other:?}"),
    }
    let second = tokio::time::timeout(Duration::from_secs(20), wire.send_message(&params, request))
        .await
        .expect("repeat send resolves from the settled row/cache, never hangs")
        .expect("repeat send answers");
    match second {
        a2a::SendMessageResponse::Message(message) => {
            assert_eq!(message.text(), Some("answered by the consumer's turn"));
        }
        other => panic!("expected a Message, got {other:?}"),
    }
    assert_eq!(
        *echo.turns.lock().unwrap(),
        1,
        "the repeat was answered without a second turn"
    );
    let _ = stop_tx.send(true);
    let _ = consumer.await;
    hub.shutdown().await;
}
