//! The bus is the ingress path: arrivals are published to JetStream first,
//! consumed ack-waiting, recorded in SurrealDB, and acked only when settled
//! (parity decisions 3, 4 and 9; pots' `src/gateway/events.ts` is the shape).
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
//!   (`tsukuyomi-ingress`), strictly in stream order, one message at a time.
//!   For each delivery it writes the `ingress` row (0019) before anything
//!   else, hands the arrival to the hub *unacked*, and acks only when that
//!   arrival settles: declined by the gate (the turn's empty answer), or the
//!   turn it woke has finished. A turn failure nacks, so the broker
//!   redelivers and the row's key dedupes it. A message that can never be an
//!   arrival (unusable payload) is terminated and logged, so nothing behind
//!   it waits forever. A row already `settled` acks at once: the redelivery
//!   of a finished arrival starts nothing.
//!
//! The consumer is one per bot, never one per channel (spec: "It is one
//! consumer per bot"). Hand-overs stay in stream order even though turns
//! run per context in the hub: the hub batches and debounces, the bus only
//! guarantees the order messages were first seen.
//!
//! The interactive wires (A2A `message/send`, OpenAI `/v1`) are *not* this
//! path: a caller there is waiting for its answer on the same connection,
//! so it stays a direct hub ask/watch. The bus carries what arrived
//! without a waiter — the platforms' inbound events — which is exactly the
//! traffic a crash used to lose.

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
/// How long a delivery may go unacked before the broker redelivers it: sized
/// for a turn, as pots sizes its ack wait — a slow turn holds its ack, and
/// the redelivery it causes is harmless (the row dedupes it).
const ACK_WAIT: Duration = Duration::from_secs(300);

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
        Ok(Self { jetstream, stream, memories, consumer_name: consumer_name.to_string(), deliver_last: false })
    }

    /// Start this bus's consumer at the last message instead of replaying
    /// the stream: a test owning a fresh consumer on a shared stream sees
    /// only what it publishes. The deployment never sets this.
    pub fn with_deliver_last(mut self) -> Self {
        self.deliver_last = true;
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

    /// The durable pull consumer that takes arrivals, created if missing.
    ///
    /// One per bot, explicit acks, `max_ack_pending` 1: the next message is
    /// handed over only after the previous one settled (or was nacked), so
    /// hand-overs are in stream order. `ack_wait` is sized for a turn.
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
                    max_ack_pending: 1,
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

    /// Run the ingress consumer until `stop` turns true: pull one, record
    /// it, hand it to the hub, settle it, ack it — in that order, per
    /// message. An in-hand message settles before the loop takes another;
    /// shutdown waits for it, so its ack or nak reaches the broker and the
    /// arrival is redelivered on the next start instead of held in limbo.
    pub async fn run<H: ?Sized>(self: Arc<Self>, hub: Arc<H>, mut stop: Stop)
    where
        H: crate::channels::Inbox,
    {
        let consumer = match self.consumer().await {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::warn!(%error, "the ingress consumer could not be made; arrivals wait on the bus");
                return;
            }
        };
        loop {
            tokio::select! {
                _ = crate::platforms::stopped(&mut stop) => break,
                fetched = consumer.fetch().max_messages(1).expires(Duration::from_secs(30)).messages() => {
                    match fetched {
                        Ok(mut messages) => {
                            while let Some(message) = messages.next().await {
                                match message {
                                    Ok(message) => self.on_arrival(message, hub.clone()).await,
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
    }

    /// One delivery: record, hand over, settle, ack — or nak/term why not.
    ///
    /// The ack means settled (decision 9): the row is written and the gate
    /// decided (declined: the hub answers empty, which is a settle), or the
    /// turn it woke has finished. A hub refusal (shut down) nacks with a
    /// short delay. A turn failure nacks: the row stands `failed`, the
    /// redelivery re-records by key and retries. An unusable payload terms:
    /// it can never become an arrival, and acking nothing behind it would
    /// wait forever — landed, logged by subject, so it is seen, not lost
    /// silently.
    async fn on_arrival<H: ?Sized>(&self, message: nats::jetstream::Message, hub: Arc<H>)
    where
        H: crate::channels::Inbox,
    {
        let subject = message.subject.to_string();
        let envelope: Envelope = match serde_json::from_slice(&message.payload) {
            Ok(envelope) => envelope,
            Err(error) => {
                tracing::warn!(%error, subject, "a bus message is not an arrival; it is terminated");
                let _ = message.ack_with(AckKind::Term).await;
                return;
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
                let _ = message.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
                return;
            }
        };
        let key = recorded.key.clone();
        if recorded.settled() {
            // A redelivery of a finished arrival: the row says settled, the
            // gate already decided — ack without handing anything over.
            let _ = message.ack().await;
            return;
        }
        let context = ContextId::from(envelope.context.clone());
        let slot = match hub.ask(context.clone(), envelope.arrival()).await {
            Ok(slot) => slot,
            Err(error) => {
                tracing::warn!(%error, context = envelope.context, "the hub refused an arrival; it is nacked for redelivery");
                let _ = message.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
                return;
            }
        };
        // Unacked while the turn runs: that is the point. A crash here
        // leaves the message for redelivery, and the row (already written)
        // dedupes it. `ack_wait` on the consumer is sized for a turn; a
        // turn longer than that redelivers mid-flight, and the second
        // delivery finds the row still `received` — recorded again under
        // the same key, handed over again, and the hub's own per-context
        // dedupe answers it with the running turn's answer rather than
        // starting a second one. Pots holds the same window and calls it
        // rare; so do we.
        match slot.await {
            Err(_) => {
                // The context's task ended under it (a panicked turn): the
                // arrival never settled. Record the failure, nak for retry.
                if let Some(keys) = key.as_ref().map(|value| vec![value.clone()]) {
                    if let Err(error) = self.memories.settle_ingress(&keys, "failed").await {
                        tracing::warn!(%error, context = envelope.context, "an arrival's failure was not kept");
                    }
                }
                tracing::warn!(context = envelope.context, "an arrival's turn ended without an answer; it is nacked for redelivery");
                let _ = message.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
            }
            Ok(Ok(_answer)) => {
                // Settled: declined (empty answer) or the turn finished.
                if let Some(keys) = key.as_ref().map(|value| vec![value.clone()]) {
                    if let Err(error) = self.memories.settle_ingress(&keys, "settled").await {
                        tracing::warn!(%error, context = envelope.context, "an arrival's settle was not kept");
                    }
                }
                if let Err(error) = message.ack().await {
                    tracing::warn!(%error, context = envelope.context, "a settled arrival could not be acked");
                }
            }
            Ok(Err(reason)) => {
                if let Some(keys) = key.as_ref().map(|value| vec![value.clone()]) {
                    if let Err(error) = self.memories.settle_ingress(&keys, "failed").await {
                        tracing::warn!(%error, context = envelope.context, "an arrival's failure was not kept");
                    }
                }
                tracing::warn!(%reason, context = envelope.context, "an arrival's turn failed; it is nacked for redelivery");
                let _ = message.ack_with(AckKind::Nak(Some(Duration::from_secs(1)))).await;
            }
        }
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
