//! The ingress consumer loop over a fake transport and a fake recorder:
//! the three orderings whose breakage silently loses or duplicates an
//! arrival — the row is recorded before the ack and the ack follows the
//! hub's accept, a settled row's redelivery acks with no second
//! hand-over, and a hub refusal naks and stands the row failed.
//!
//! No broker, no database, no timers: deliveries queue in memory, the
//! hub parks its slots until the test answers them, and every wait is a
//! condition on the shared log the fakes append to. What is deliberately
//! not doubled here is the store: `Memories::record_ingress`'s upsert and
//! read-back are the store's contract (pinned against the real schema
//! elsewhere); the fake recorder honours only the row semantics the bus
//! loop branches on — upsert to `received`, a settled row answers
//! settled, a `failed` row goes back to `received`, only a `received`
//! row settles — and logs each call so the loop's ordering is visible.
//! The fake transport likewise skips JetStream's `Nats-Msg-Id` window:
//! a republish is a new delivery, and the row key is the dedupe under
//! test, exactly as in production outside the window.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{Notify, oneshot};
use tsukuyomi::channels::{Answer, ContextId, Inbox, Message, Reply, Watch};
use tsukuyomi::ingress::{Acker, Bus, Delivery, Envelope, IngressRecorder, Transport};
use tsukuyomi_store::Received;

const CTX: &str = "discord:#ingress";

/// Everything the fakes append to, in call order, plus the rows and asks
/// the assertions read. One log, so an ordering assertion is a position
/// comparison, not a race between three recordings.
#[derive(Default)]
struct LogState {
    events: Vec<String>,
    rows: HashMap<String, Received>,
    asked: Vec<(ContextId, String)>,
    acks: Vec<u64>,
    naks: Vec<u64>,
}

impl LogState {
    fn row_state(&self, conversation: &str, message_id: &str) -> Option<String> {
        let key = serde_json::json!([conversation, message_id]).to_string();
        self.rows.get(&key).map(|row| row.state.clone())
    }

    fn position(&self, event: &str) -> Option<usize> {
        self.events.iter().position(|seen| seen == event)
    }
}

struct Log {
    state: Mutex<LogState>,
    notify: Notify,
}

impl Default for Log {
    fn default() -> Self {
        Self { state: Mutex::new(LogState::default()), notify: Notify::new() }
    }
}

impl Log {
    fn lock(&self) -> MutexGuard<'_, LogState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn told(&self) {
        self.notify.notify_waiters();
    }

    /// Wait until `cond` reads true of the log. Interest is registered
    /// before the check, so a call landing between the check and the
    /// wait still wakes this — a condition wait, never a timed poll.
    async fn wait_for(&self, _what: &str, mut cond: impl FnMut(&LogState) -> bool) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if cond(&self.lock()) {
                return;
            }
            notified.await;
        }
    }

    fn asked(&self) -> Vec<(ContextId, String)> {
        self.lock().asked.clone()
    }

    fn note_ask(&self, context: ContextId, text: &str) {
        let mut state = self.lock();
        state.asked.push((context, text.to_string()));
        state.events.push(format!("ask:{text}"));
        drop(state);
        self.told();
    }

    fn note_ack(&self, seq: u64) {
        let mut state = self.lock();
        state.acks.push(seq);
        state.events.push(format!("ack:{seq}"));
        drop(state);
        self.told();
    }

    fn note_nak(&self, seq: u64) {
        let mut state = self.lock();
        state.naks.push(seq);
        state.events.push(format!("nak:{seq}"));
        drop(state);
        self.told();
    }

    fn note_term(&self, seq: u64) {
        let mut state = self.lock();
        state.events.push(format!("term:{seq}"));
        drop(state);
        self.told();
    }

    /// The recorder's record, with the store's row semantics (see the
    /// module doc): a settled row answers as it stands, anything else
    /// is upserted to `received` under `key`.
    fn record_row(&self, incoming: &Received, key: Value) -> Received {
        let mut state = self.lock();
        let key_text = key.to_string();
        if let Some(standing) = state.rows.get(&key_text)
            && standing.state == "settled"
        {
            let standing = standing.clone();
            state.events.push("record:settled".to_string());
            drop(state);
            self.told();
            return standing;
        }
        let mut row = incoming.clone();
        row.key = Some(key);
        row.state = "received".to_string();
        state.events.push("record:received".to_string());
        state.rows.insert(key_text, row.clone());
        drop(state);
        self.told();
        row
    }

    fn settle_rows(&self, keys: &[Value], state_name: &str) {
        let mut state = self.lock();
        for key in keys {
            if let Some(row) = state.rows.get_mut(&key.to_string())
                && row.state == "received"
            {
                row.state = state_name.to_string();
            }
        }
        state.events.push(format!("settle:{state_name}"));
        drop(state);
        self.told();
    }
}

/// One delivery's acker: the call is the record.
struct FakeAcker {
    seq: u64,
    log: Arc<Log>,
}

#[async_trait]
impl Acker for FakeAcker {
    async fn ack(&self) -> Result<(), String> {
        self.log.note_ack(self.seq);
        Ok(())
    }

    async fn nak(&self, _delay: Option<std::time::Duration>) -> Result<(), String> {
        self.log.note_nak(self.seq);
        Ok(())
    }

    async fn term(&self) -> Result<(), String> {
        self.log.note_term(self.seq);
        Ok(())
    }
}

/// Publish enqueues a delivery; fetch waits for one, then drains what
/// else is already queued (the bus's batch of eight), never a timer.
struct FakeTransport {
    queue: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<Delivery>>,
    sender: tokio::sync::mpsc::UnboundedSender<Delivery>,
    next: AtomicU64,
    log: Arc<Log>,
}

impl FakeTransport {
    fn new(log: Arc<Log>) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self {
            queue: tokio::sync::Mutex::new(receiver),
            sender,
            next: AtomicU64::new(1),
            log,
        }
    }
}

#[async_trait]
impl Transport for FakeTransport {
    async fn publish(
        &self,
        subject: &str,
        _dedupe_id: &str,
        payload: Vec<u8>,
    ) -> Result<(), String> {
        let seq = self.next.fetch_add(1, Ordering::SeqCst);
        let acker = Arc::new(FakeAcker { seq, log: Arc::clone(&self.log) });
        let _ = self.sender.send(Delivery::new(subject.to_string(), payload, acker));
        Ok(())
    }

    async fn open(&self, _deliver_last: bool) -> Result<(), String> {
        Ok(())
    }

    async fn fetch(
        &self,
        max_messages: usize,
        _expires: std::time::Duration,
    ) -> Result<
        std::pin::Pin<Box<dyn futures::stream::Stream<Item = Delivery> + Send>>,
        String,
    > {
        // Wait for the first queued delivery (the reshape this replaces
        // waited out the batch), then stream it with whatever is already
        // queued behind it up to the batch size.
        let mut queue = self.queue.lock().await;
        let Some(first) = queue.recv().await else {
            return Ok(Box::pin(futures::stream::empty::<Delivery>()));
        };
        let mut batch = vec![first];
        while batch.len() < max_messages {
            match queue.try_recv() {
                Ok(delivery) => batch.push(delivery),
                Err(_) => break,
            }
        }
        Ok(Box::pin(futures::stream::iter(batch)))
    }

    async fn reset_for_test(&self, _stream_name: &str) -> Result<(), String> {
        Ok(())
    }
}

/// The recorder fake: `record_ingress`/`settle_ingress` over the log's
/// rows, with the semantics named in the module doc and nothing of the
/// database around them.
struct FakeRecorder {
    log: Arc<Log>,
    next: AtomicU64,
}

#[async_trait]
impl IngressRecorder for FakeRecorder {
    async fn record_ingress(
        &self,
        conversation: &str,
        arrival: &Received,
    ) -> Result<Received, String> {
        let key = match (&arrival.key, &arrival.message_id) {
            (Some(key), _) => key.clone(),
            (None, Some(message_id)) => serde_json::json!([conversation, message_id]),
            (None, None) => {
                Value::String(format!("fake-{}", self.next.fetch_add(1, Ordering::SeqCst)))
            }
        };
        Ok(self.log.record_row(arrival, key))
    }

    async fn settle_ingress(&self, keys: &[Value], state: &str) -> Result<(), String> {
        self.log.settle_rows(keys, state);
        Ok(())
    }
}

/// The hub stand-in: every ask is logged, and the first one parks
/// inside `ask` until the test releases it — the hub-queue backpressure
/// `Hub::ask` contracts — so "not acked yet" is a state the test can
/// read, not a moment it has to catch: the bus acks only once `ask`
/// returns. The reply slot the ask hands back then parks until the
/// test answers it, or the ask is refused outright when `refuse`.
struct ScriptHub {
    log: Arc<Log>,
    parked: Mutex<Vec<oneshot::Sender<Reply>>>,
    refuse: AtomicBool,
    ask_release: Mutex<Option<oneshot::Sender<()>>>,
    ask_gate: Mutex<Option<oneshot::Receiver<()>>>,
}

impl ScriptHub {
    fn new(log: Arc<Log>) -> Self {
        let (release, gate) = oneshot::channel();
        Self {
            log,
            parked: Mutex::new(Vec::new()),
            refuse: AtomicBool::new(false),
            ask_release: Mutex::new(Some(release)),
            ask_gate: Mutex::new(Some(gate)),
        }
    }

    fn refuse(&self) {
        self.refuse.store(true, Ordering::SeqCst);
    }

    /// Let the parked `ask` return, as the hub does when its queue has room.
    fn release_ask(&self) {
        let release = self.ask_release.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        if let Some(release) = release {
            let _ = release.send(());
        }
    }

    fn answer_parked(&self, text: &str) {
        let parked = std::mem::take(
            &mut *self.parked.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        for sender in parked {
            let _ = sender.send(Ok(Arc::new(Answer::new("test-turn", text.to_string()))));
        }
    }
}

#[async_trait]
impl Inbox for ScriptHub {
    async fn ask(
        &self,
        context: ContextId,
        arrival: Message,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        self.log.note_ask(context.clone(), &arrival.text());
        if self.refuse.load(Ordering::SeqCst) {
            return Err(tsukuyomi::channels::Error::Closed { context: context.to_string() });
        }
        let gate = self.ask_gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        let (sender, receiver) = oneshot::channel();
        self.parked
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(sender);
        Ok(receiver)
    }

    async fn watch(
        &self,
        _context: ContextId,
        _arrival: Message,
    ) -> Result<Watch, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed { context: "ingress test".to_string() })
    }

    async fn follow(
        &self,
        _context: ContextId,
        _message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, tsukuyomi::channels::Error> {
        Err(tsukuyomi::channels::Error::Closed { context: "ingress test".to_string() })
    }
}

fn envelope(message_id: &str, text: &str) -> Envelope {
    let mut message = Message::say(text).by("discord:@42");
    message.message_id = Some(message_id.to_string());
    Envelope { context: CTX.to_string(), message }
}

/// A bus over the fakes, its consumer running against the script hub.
struct Harness {
    bus: Arc<Bus>,
    hub: Arc<ScriptHub>,
    log: Arc<Log>,
    stop: tokio::sync::watch::Sender<bool>,
    consumer: tokio::task::JoinHandle<()>,
}

impl Harness {
    fn start() -> Self {
        let log = Arc::new(Log::default());
        let bus = Arc::new(Bus::over(
            Arc::new(FakeTransport::new(Arc::clone(&log))),
            Arc::new(FakeRecorder { log: Arc::clone(&log), next: AtomicU64::new(1) }),
        ));
        let hub = Arc::new(ScriptHub::new(Arc::clone(&log)));
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let consumer = tokio::spawn({
            let bus = Arc::clone(&bus);
            let hub = Arc::clone(&hub);
            async move { bus.run(hub, stopping).await }
        });
        Self { bus, hub, log, stop, consumer }
    }

    async fn finish(self) {
        let _ = self.stop.send(true);
        let _ = self.consumer.await;
    }
}

#[tokio::test]
async fn a_recorded_arrival_acks_only_after_the_hub_accepts() {
    let harness = Harness::start();
    harness
        .bus
        .publish(&envelope("m1", "is the deploy done?"))
        .await
        .expect("published");

    // The ask is parked inside the hub (its queue backpressuring), and
    // the row stands `received`: record, then ask, and no ack can have
    // happened yet — the ack follows the ask's return, not the turn.
    harness.log.wait_for("the hand-over", |state| !state.asked.is_empty()).await;
    assert_eq!(
        harness.log.asked(),
        vec![(ContextId::from(CTX), "is the deploy done?".to_string())]
    );
    {
        let state = harness.log.lock();
        assert_eq!(state.row_state(CTX, "m1").as_deref(), Some("received"));
        assert!(state.acks.is_empty(), "acked before the hub accepted: {:?}", state.events);
        let record = state.position("record:received").expect("recorded first");
        let ask = state.position("ask:is the deploy done?").expect("then asked");
        assert!(record < ask, "recorded before hand-over: {:?}", state.events);
    }

    // Release the ask: it returns (its slot parked with the test), the
    // bus acks — only now — and the settle waiter owns the slot.
    harness.hub.release_ask();
    harness.log.wait_for("the ack", |state| !state.acks.is_empty()).await;
    harness.hub.answer_parked("the deploy is done");
    harness
        .log
        .wait_for("the settle", |state| state.row_state(CTX, "m1").as_deref() == Some("settled"))
        .await;
    {
        let state = harness.log.lock();
        let record = state.position("record:received").expect("recorded");
        let ask = state.position("ask:is the deploy done?").expect("asked");
        let ack = state.position("ack:1").expect("acked after the accept");
        let settle = state.position("settle:settled").expect("settled out of band");
        assert!(record < ask && ask < ack && ack < settle, "record → ask → ack → settle: {:?}", state.events);
    }
    harness.finish().await;
}

#[tokio::test]
async fn a_settled_rows_redelivery_acks_with_no_second_hand_over() {
    let harness = Harness::start();
    let envelope = envelope("m3", "first time");
    harness.bus.publish(&envelope).await.expect("published");
    harness.log.wait_for("the first hand-over", |state| !state.asked.is_empty()).await;
    harness.hub.release_ask();
    // Past the ack the ask has returned and its slot is parked with us.
    harness.log.wait_for("the first ack", |state| !state.acks.is_empty()).await;
    harness.hub.answer_parked("already answered");
    harness
        .log
        .wait_for("the settle", |state| state.row_state(CTX, "m3").as_deref() == Some("settled"))
        .await;

    // The redelivery (a republish outside the dedupe window): it is
    // recorded against the settled row and acked — the second ack is
    // the proof it was consumed — and no second ask follows it, because
    // the settled branch hands nothing over.
    harness.bus.publish(&envelope).await.expect("republished");
    harness.log.wait_for("the redelivery ack", |state| state.acks.len() >= 2).await;
    assert_eq!(harness.log.asked().len(), 1, "a settled redelivery starts no second hand-over");
    {
        let state = harness.log.lock();
        assert!(
            state.position("record:settled").is_some(),
            "the redelivery recorded against the settled row: {:?}",
            state.events
        );
    }
    harness.finish().await;
}

#[tokio::test]
async fn a_hub_refusal_naks_and_stands_the_row_failed() {
    let harness = Harness::start();
    harness.hub.refuse();
    harness.bus.publish(&envelope("m4", "deploy please")).await.expect("published");

    harness.log.wait_for("the nak", |state| !state.naks.is_empty()).await;
    let state = harness.log.lock();
    assert!(state.acks.is_empty(), "a refused arrival is never acked: {:?}", state.events);
    assert_eq!(state.row_state(CTX, "m4").as_deref(), Some("failed"));
    let settle = state.position("settle:failed").expect("the row stands failed");
    let nak = state.position("nak:1").expect("then nacked for redelivery");
    assert!(settle < nak, "failed before the nak: {:?}", state.events);
    drop(state);
    harness.finish().await;
}
