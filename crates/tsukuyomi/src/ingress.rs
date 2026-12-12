//! The bus is the ingress path: arrivals are published to JetStream first,
//! recorded in SurrealDB before they are acked, and handed over per context
//! concurrently — record in stream order, execution fanned out, settle
//! written out of band (parity decisions 3, 4 and 9; docs/a2a-native.md,
//! "Concurrency across contexts").
//!
//! Two halves, one stream (`TSUKUYOMI_WAKE`, subjects `arrivals.>`):
//!
//! * **Publish** — an in-process platform (Discord gateway, Delta watch,
//!   terminal) hands its arrival to [`Bus::publish`] instead of the hub: the
//!   payload goes on the stream with `Nats-Msg-Id` set from the platform id
//!   (JetStream's short dedupe window only), and the server's ack is awaited
//!   before the platform moves on. A publish the bus will not keep is an
//!   error to the platform, never a silent drop — and never a fallback that
//!   bypasses the row: queue first, DB second, ack on settle.
//! * **Consume** — [`Bus::run`] pulls with one durable consumer
//!   (`tsukuyomi-ingress`). For each delivery it writes the `ingress` row
//!   (0019) in stream order, then queues the hand-over on that context's
//!   own dispatcher: records in stream order, hand-overs fanned out per
//!   context. Each context's dispatcher hands its arrivals to the hub in
//!   the order they were recorded while other contexts proceed, each
//!   context's own hub task serializes its turns, and the settle is
//!   written by a spawned waiter when the turn ends. A hub refusal nacks
//!   (the broker redelivers; the row's key dedupes it). A message that
//!   can never be an arrival (unusable payload) is terminated and logged,
//!   so nothing behind it waits forever. A row already `settled` acks at
//!   once: the redelivery of a finished arrival starts nothing.
//!
//! The consumer is one per bot, never one per channel (spec: "It is one
//! consumer per bot"). Records stay in stream order even though turns run
//! per context in the hub: the hub batches and debounces, the bus only
//! guarantees the order messages were first recorded.
//!
//! The interactive wires (A2A `message/send`, OpenAI `/v1`) are *not* this
//! path: a caller there is waiting for its answer on the same connection,
//! so it stays a direct hub ask/watch. The bus carries what arrived
//! without a waiter — the platforms' inbound events — which is exactly the
//! traffic a crash used to lose.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use nats::jetstream::consumer::pull;
use nats::jetstream::message::AckKind;
use nats::jetstream::stream::{Config as StreamConfig, RetentionPolicy, StorageType};
use nats::{HeaderMap, HeaderValue};
use futures::StreamExt;
use tsukuyomi_store::Memories;
use tsukuyomi_store::Received;

use crate::channels::{Arrival, ContextId};
use crate::platforms::Stop;

/// The stream arrivals live in, one per bot process's bus.
pub const STREAM: &str = "TSUKUYOMI_WAKE";
/// The durable consumer that takes arrivals off it: one per bot.
pub const CONSUMER: &str = "tsukuyomi-ingress";
/// The subject family arrivals are published under.
pub const SUBJECTS: &str = "arrivals.>";
/// How long a pulled message may sit unacked before the broker
/// redelivers it. The ack follows the hand-over, which may wait behind
/// its own context's queue, so a redelivery during that wait hands a
/// copy over again — the row key and the hub's message-id dedupe are
/// what make that harmless. A crash-recovery bound, not a turn bound.
const ACK_WAIT: Duration = Duration::from_secs(30);

/// One recorded arrival's hand-over — ask, ack, and the settle waiter —
/// as a future the consumer loop has not polled yet. Boxed, so recording
/// a delivery never names the broker's acker type and never polls the
/// hand-over: polling is the context dispatcher's job (see [`Bus::run`]).
type HandOver = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The hand-over queue and task of one context. The queue is FIFO by
/// construction, which is what makes a dispatcher's hand-overs happen in
/// the order their arrivals were recorded.
type Dispatcher = (tokio::sync::mpsc::UnboundedSender<HandOver>, tokio::task::JoinHandle<()>);

/// One arrival as it travels: the payload is the arrival itself (spec:
/// superseded 2026-12-11 — the queue carries the arrival and the row is
/// written from it), never a bare reference.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Envelope {
    /// The conversation key, such as `discord:#123`.
    pub context: String,
    /// The platform's id for it, when it has one: the dedupe key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// Who it is from, as an address. `None` for the bot's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub person: Option<String>,
    /// What the turn is told, verbatim.
    pub text: String,
    /// Whether it was meant for the bot.
    pub addressed: bool,
}

impl Envelope {
    /// The envelope for an arrival in `context`.
    pub fn new(context: &str, arrival: &Arrival) -> Self {
        Self {
            context: context.to_string(),
            message_id: arrival.message_id.clone(),
            person: arrival.person.clone(),
            text: arrival.text.clone(),
            addressed: arrival.addressed,
        }
    }

    /// The arrival this envelope carries.
    pub fn arrival(&self) -> Arrival {
        Arrival {
            message_id: self.message_id.clone(),
            person: self.person.clone(),
            text: self.text.clone(),
            addressed: self.addressed,
            // The bus carries arrivals, not a sender's tools or their
            // answers: those ride the waiting connection that asked.
            offered: Vec::new(),
            tool_answers: Vec::new(),
        }
    }

    /// The stream subject an envelope is published on: the context rides in
    /// the payload (a `discord:#123` is not a subject token), the subject is
    /// the family.
    pub fn subject() -> &'static str {
        "arrivals.message"
    }

    /// The JetStream dedupe id for this envelope: the platform id when there
    /// is one (its window is short — the database key is the permanent
    /// dedupe), else the context and text, which collide only for a true
    /// redelivery of the same words.
    pub fn dedupe_id(&self) -> String {
        match &self.message_id {
            Some(id) => format!("{}:{}", self.context, id),
            None => format!("{}:{}", self.context, self.text),
        }
    }
}

/// The bus: a JetStream context, the ingress stream, and where arrivals are
/// recorded before they are acked.
pub struct Bus {
    jetstream: nats::jetstream::Context,
    stream: nats::jetstream::stream::Stream,
    memories: Memories,
    /// The durable consumer's name on this bus: the deployment's one
    /// consumer (`tsukuyomi-ingress`), or a test's own. Named explicitly so
    /// tests sharing one stream never fetch each other's arrivals.
    consumer_name: String,
    /// Where a new consumer starts: `All` for the deployment (a down bot
    /// replays what it missed, deduped by row), `Last` for a test's own
    /// consumer on the shared stream (no replay of earlier tests'
    /// arrivals into this test's hub).
    deliver_last: bool,
    /// How long one fetch may batch before yielding: 30s in deployment,
    /// near-zero in tests so a published arrival is handed over promptly
    /// instead of at the batch's expiry.
    fetch_expires: Duration,
}

impl Bus {
    /// Connect to the bus at `url`, make `memories` the record, and make
    /// sure the ingress stream exists.
    ///
    /// `Limits` retention with a file store: arrivals must outlive their
    /// consumer (a down bot still has them at the next start — where the
    /// rows they already made dedupe the replay), and messages leave the
    /// stream only by ack, never by age.
    pub async fn connect(url: &str, memories: Memories) -> Result<Self, String> {
        Self::connect_named(url, memories, STREAM, CONSUMER).await
    }

    /// Connect with explicit stream/consumer names: the live test's door,
    /// so each test owns its consumer instead of sharing the deployment's
    /// one (a parked unacked message on the shared consumer would block
    /// every later fetch behind `max_ack_pending: 1`).
    pub async fn connect_named(
        url: &str,
        memories: Memories,
        stream_name: &str,
        consumer_name: &str,
    ) -> Result<Self, String> {
        let client = nats::connect(url)
            .await
            .map_err(|error| format!("connecting to the bus at {url}: {error}"))?;
        let jetstream = nats::jetstream::new(client);
        let stream = jetstream
            .get_or_create_stream(StreamConfig {
                name: stream_name.to_string(),
                subjects: vec![SUBJECTS.to_string()],
                retention: RetentionPolicy::Limits,
                storage: StorageType::File,
                ..Default::default()
            })
            .await
            .map_err(|error| format!("the ingress stream {stream_name}: {error}"))?;
        Ok(Self { jetstream, stream, memories, consumer_name: consumer_name.to_string(), deliver_last: false, fetch_expires: Duration::from_secs(30) })
    }

    /// Start this bus's consumer at the last message instead of replaying
    /// the stream: a test owning a fresh consumer on a shared stream sees
    /// only what it publishes. The deployment never sets this.
    pub fn with_deliver_last(mut self) -> Self {
        self.deliver_last = true;
        self
    }

    /// Shorten the fetch batch (tests; see the field).
    pub fn with_fetch_expires(mut self, expires: Duration) -> Self {
        self.fetch_expires = expires;
        self
    }

    /// Delete this bus's stream, so a fresh connect starts empty: the live
    /// test's door for clearing prior runs' arrivals (a `Last` consumer on a
    /// dirty stream still replays undelivered parked messages). Production
    /// never calls this.
    pub async fn reset_for_test(&self, stream_name: &str) -> Result<(), String> {
        self.jetstream
            .delete_stream(stream_name)
            .await
            .map(|_| ())
            .map_err(|error| format!("deleting the ingress stream {stream_name}: {error}"))
    }

    /// Publish one arrival durably and wait until the broker has it.
    ///
    /// `Nats-Msg-Id` is set from the platform id (or context+words when
    /// there is none): a duplicate publish inside the window is answered
    /// with the first sequence and stores nothing more. Outside the window
    /// the database key is the dedupe — this publish is only the doorbell's
    /// short memory, never where permanent dedupe lives (decision 9).
    pub async fn publish(&self, envelope: &Envelope) -> Result<(), String> {
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", HeaderValue::from(envelope.dedupe_id().as_str()));
        let payload = serde_json::to_vec(envelope)
            .map_err(|error| format!("encoding an arrival for the bus: {error}"))?;
        self.jetstream
            .publish_with_headers(Envelope::subject(), headers, payload.into())
            .await
            .map_err(|error| format!("publishing an arrival to the bus: {error}"))?
            .await
            .map_err(|error| format!("the bus did not keep an arrival: {error}"))?;
        Ok(())
    }

    /// Publish a retry of an arrival the bus already kept: same envelope
    /// (so the same ingress row key), but a fresh `Nats-Msg-Id` — the
    /// stream's own dedupe would otherwise swallow the retry inside its
    /// window. The database key is the permanent dedupe; this header is
    /// only the doorbell's short memory, so a retry legitimately re-sounds
    /// it and lets the row dedupe.
    pub async fn publish_retry(&self, envelope: &Envelope) -> Result<(), String> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "Nats-Msg-Id",
            HeaderValue::from(format!("{}:{}", envelope.dedupe_id(), crate::id())),
        );
        let payload = serde_json::to_vec(envelope)
            .map_err(|error| format!("encoding an arrival for the bus: {error}"))?;
        self.jetstream
            .publish_with_headers(Envelope::subject(), headers, payload.into())
            .await
            .map_err(|error| format!("publishing an arrival retry to the bus: {error}"))?
            .await
            .map_err(|error| format!("the bus did not keep an arrival retry: {error}"))?;
        Ok(())
    }

    /// The durable pull consumer that takes arrivals, created if missing.
    ///
    /// One per bot, explicit acks. Records stay in stream order (pull,
    /// record — cheap, bounded); execution fans out per context (see
    /// `run`), so a hung turn stalls only its own context, never the bot.
    pub async fn consumer(
        &self,
    ) -> Result<nats::jetstream::consumer::Consumer<pull::Config>, String> {
        self.stream
            .get_or_create_consumer(
                &self.consumer_name,
                pull::Config {
                    durable_name: Some(self.consumer_name.clone()),
                    filter_subject: SUBJECTS.to_string(),
                    ack_policy: nats::jetstream::consumer::AckPolicy::Explicit,
                    ack_wait: ACK_WAIT,
                    max_ack_pending: 64,
                    deliver_policy: if self.deliver_last {
                        nats::jetstream::consumer::DeliverPolicy::Last
                    } else {
                        nats::jetstream::consumer::DeliverPolicy::All
                    },
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("the ingress consumer {}: {error}", self.consumer_name))
    }

    /// Run the ingress consumer until `stop` turns true: pull up to eight,
    /// record each in stream order, and queue each hand-over on its
    /// context's dispatcher — records in stream order, hand-overs fanned
    /// out per context. The recording half never waits on a hand-over: a
    /// context whose hub queue is full backpressures only its own
    /// dispatcher, while the loop goes on recording other contexts'
    /// arrivals. Shutdown stops pulling, then drains: every dispatcher
    /// finishes the hand-overs already queued for it — ask and ack,
    /// against a still-living hub, which the caller shuts down only once
    /// this returns — before `run` ends. The settle waiters those
    /// hand-overs spawned stay detached, settling their rows out of band
    /// exactly as before (see [`Self::record_arrival`]).
    pub async fn run<H>(self: Arc<Self>, hub: Arc<H>, mut stop: Stop)
    where
        H: crate::channels::Inbox + ?Sized,
    {
        let consumer = match self.consumer().await {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::warn!(%error, "the ingress consumer could not be made; arrivals wait on the bus");
                return;
            }
        };
        // One hand-over dispatcher per context, started at its first
        // recorded arrival and kept for the run's life (the hub keeps a
        // task per context the same way). A dispatcher's queue holds
        // only unacked deliveries — the ack follows its ask — so the
        // broker's `max_ack_pending` bounds how deep all of them together
        // can get; the channel itself need not be bounded to bound that.
        let mut dispatchers: HashMap<ContextId, Dispatcher> = HashMap::new();
        loop {
            tokio::select! {
                _ = crate::platforms::stopped(&mut stop) => break,
                fetched = consumer.fetch().max_messages(8).expires(self.fetch_expires).messages() => {
                    match fetched {
                        Ok(mut messages) => {
                            while let Some(message) = messages.next().await {
                                match message {
                                    Ok(message) => {
                                        if let Some((context, hand_over)) =
                                            self.record_arrival(message, hub.clone()).await
                                        {
                                            let queued = {
                                                let (queue, _) = dispatchers.entry(context.clone()).or_insert_with(|| {
                                                    let (queue, mut hand_overs) =
                                                        tokio::sync::mpsc::unbounded_channel::<HandOver>();
                                                    let task = tokio::spawn(async move {
                                                        while let Some(hand_over) = hand_overs.recv().await {
                                                            hand_over.await;
                                                        }
                                                    });
                                                    (queue, task)
                                                });
                                                queue.send(hand_over).is_ok()
                                            };
                                            if !queued {
                                                // The dispatcher is gone (its task ended under
                                                // it): the hand-over was never asked and its
                                                // delivery never acked, so the broker redelivers
                                                // it and the row — `received`, standing in the
                                                // store — dedupes the replay. Logged, not lost
                                                // silently; the next arrival for the context
                                                // starts a fresh dispatcher.
                                                tracing::warn!(context = %context, "a recorded arrival's hand-over dispatcher is gone; the delivery stays unacked for redelivery");
                                                dispatchers.remove(&context);
                                            }
                                        }
                                    }
                                    Err(error) => tracing::warn!(%error, "an arrival could not be read from the bus"),
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, "fetching arrivals failed");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        }
        // Stop has ended the pulling. Dropping each sender closes its
        // queue; a dispatcher drains what is already queued for it —
        // every ask and ack above — and then ends, and each is awaited
        // here, before the caller closes the hub under them. A dispatcher
        // blocked on a full hub queue waits as it did inline before: a
        // hung context holds shutdown, as a hung turn holds
        // `Hub::shutdown`, and nothing queued is dropped on the way out.
        for (context, (queue, task)) in dispatchers {
            drop(queue);
            if let Err(error) = task.await {
                tracing::warn!(%error, context = %context, "a context's hand-over dispatcher did not end cleanly");
            }
        }
    }

    /// One delivery, recording half: decode, write the `ingress` row, and
    /// answer the hand-over still to do — `None` when the delivery is
    /// finished here (termed, nacked for redelivery, or acked as an
    /// already-settled row). The hand-over future asks, acks and spawns
    /// the settle waiter when the context's dispatcher polls it; this
    /// half never awaits it, which is the fan-out: the loop records in
    /// stream order and moves on, however long a hand-over waits on its
    /// own context's hub queue.
    ///
    /// The ack follows a successful hand-over (decision 9, fan-out shape):
    /// the row is written and the hub accepted the arrival; the row's
    /// settle (`settled`/`failed`) is written by the spawned waiter when
    /// the turn ends. A hub refusal naks: the broker redelivers and the
    /// row's key dedupes it. A crash between ask and ack is the one
    /// window that strands a `received` row until a re-publish — stated
    /// in parity, not hidden. An unusable payload terms: it can never
    /// become an arrival, and acking nothing behind it would wait
    /// forever — landed, logged by subject, so it is seen, not lost
    /// silently.
    async fn record_arrival<H>(
        &self,
        message: nats::jetstream::Message,
        hub: Arc<H>,
    ) -> Option<(ContextId, HandOver)>
    where
        H: crate::channels::Inbox + ?Sized,
    {
        // Split first: the payload is ours to read now, the acker is ours
        // to ack with once the arrival is recorded AND handed over. The
        // acker moves into the hand-over future below, unpolled until its
        // context's dispatcher takes it.
        let (raw, _acker) = message.split();
        let subject = raw.subject.to_string();
        let envelope: Envelope = match serde_json::from_slice(&raw.payload) {
            Ok(envelope) => envelope,
            Err(error) => {
                tracing::warn!(%error, subject, "a bus message is not an arrival; it is terminated");
                let _ = _acker.ack_with(AckKind::Term).await;
                return None;
            }
        };
        let incoming = Received::new(
            envelope.message_id.clone(),
            envelope.person.clone(),
            envelope.text.clone(),
            envelope.addressed,
        );
        let recorded = match self.memories.record_ingress(&envelope.context, &incoming).await {
            Ok(recorded) => recorded,
            Err(error) => {
                // Nothing was kept, so nothing may be acked: nak and let the
                // broker bring it again once the store is back.
                tracing::warn!(%error, context = envelope.context, "an arrival could not be recorded; it is nacked for redelivery");
                let _ = _acker.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
                return None;
            }
        };
        if recorded.settled() {
            // A redelivery of a finished arrival: the row says settled, the
            // gate already decided — ack without handing anything over.
            let _ = _acker.ack().await;
            return None;
        }
        let key = recorded.key.clone();
        let context = ContextId::from(envelope.context.clone());
        let arrival = envelope.arrival();
        let memories = self.memories.clone();
        let context_name = envelope.context.clone();
        let acker = _acker;
        // The hand-over, unpolled: it asks the hub (awaiting room in that
        // context's queue, as `Hub::ask` contracts), acks once accepted,
        // and spawns the settle waiter. Polled only by this context's
        // dispatcher, sequentially with the context's other hand-overs —
        // and the loop queued it only after this recording, in stream
        // order — so same-context hand-overs reach the hub in the order
        // their rows were written, while other contexts' dispatchers run
        // their own hand-overs meanwhile.
        let hand_over = async move {
            let slot = match hub.ask(context.clone(), arrival).await {
                Ok(slot) => slot,
                Err(error) => {
                    // The hub refused (shut down): not acked — the broker
                    // redelivers, and the row's key dedupes the replay. Mark
                    // the row failed so a later read names what happened.
                    tracing::warn!(%error, context = context_name.as_str(), "the hub refused a recorded arrival; it is nacked for redelivery");
                    if let Some(keys) = key.as_ref().map(|value| vec![value.clone()]) {
                        let _ = memories.settle_ingress(&keys, "failed").await;
                    }
                    let _ = acker.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
                    return;
                }
            };
            // Handed over: ack now. A crash before this ack redelivers (the
            // row dedupes); a crash after it but before the turn ends strands
            // the row `received` until a re-publish — the stated contract
            // (parity), not a silent loss: the record stands.
            if let Err(error) = acker.ack().await {
                tracing::warn!(%error, context = context_name.as_str(), "a handed-over arrival could not be acked");
            }
            // Fan out: the settle-waiter owns the slot to the end of its turn;
            // the dispatcher moves to the context's next hand-over meanwhile.
            // The waiter is detached, as before: a graceful shutdown's
            // `run` drain awaits the hand-overs above, then the caller
            // closes the hub, whose shutdown lets running and queued turns
            // finish — the slot resolves, and the waiter writes the settle
            // from the store handle it holds. Exit before that write and
            // the row stands `received` over a turn the store already
            // recorded: stale bookkeeping, never a lost arrival.
            tokio::spawn(async move {
                let state = match slot.await {
                    Ok(Ok(_)) => "settled",
                    Ok(Err(reason)) => {
                        tracing::warn!(%reason, context = context_name, "an arrival's turn failed; its row stands failed for the retry's key");
                        "failed"
                    }
                    Err(_) => {
                        tracing::warn!(context = context_name, "an arrival's turn ended without an answer; its row stands failed");
                        "failed"
                    }
                };
                if let Some(keys) = key.as_ref().map(|value| vec![value.clone()])
                    && let Err(error) = memories.settle_ingress(&keys, state).await
                {
                    tracing::warn!(%error, context = context_name, "an arrival's settle was not kept");
                }
            });
        };
        Some((context, Box::pin(hand_over)))
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope(message_id: Option<&str>) -> Envelope {
        Envelope {
            context: "discord:#123".to_string(),
            message_id: message_id.map(str::to_string),
            person: Some("discord:@42".to_string()),
            text: "hello".to_string(),
            addressed: true,
        }
    }

    #[test]
    fn a_platform_id_is_the_dedupe_id() {
        assert_eq!(envelope(Some("998877")).dedupe_id(), "discord:#123:998877");
    }

    #[test]
    fn without_one_the_words_are() {
        let mut e = envelope(None);
        e.text = "hi".to_string();
        assert_eq!(e.dedupe_id(), "discord:#123:hi");
    }

    #[test]
    fn an_envelope_round_trips_through_json() {
        let e = envelope(Some("1"));
        let bytes = serde_json::to_vec(&e).expect("an envelope");
        let back: Envelope = serde_json::from_slice(&bytes).expect("back");
        assert_eq!(back.context, e.context);
        assert_eq!(back.message_id, e.message_id);
        assert_eq!(back.arrival().text, "hello");
    }
}
