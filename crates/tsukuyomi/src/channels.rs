//! One channel, one task, one turn at a time.
//!
//! A message arrives from a platform, is given an address (`discord:#12345`, `slack:C…`,
//! `telegram:1234`), becomes an event, and wakes the loop; a reply goes back the same way.
//! That address is also the A2A **context id**: the identity the loop and the store are keyed
//! by, and the `contextId` every message in the chat carries. [`ContextId`] is that string.
//!
//! Two problems this module owns, and neither is a parsing problem:
//!
//! * **one conversation per channel.** A conversation is keyed by its channel and nothing
//!   else: a Discord thread and a web page are two conversations, and neither continues the
//!   other by accident. Context crosses them because the agent goes and reads it — a tool
//!   that answers with another context's entries, the way a colleague asks what happened in
//!   the other room — not because the key quietly merged them.
//! * **a platform's limits are the platform's.** A message has a length, a file has a size,
//!   a card has a schema. Each channel type says what fits and how buttons, forms and tables
//!   travel on it; nothing above this module should know that Discord calls it a component.
//!
//! # The shard
//!
//! The rule this module exists for is that **each context is driven by its own task**: it
//! takes that context's arrivals, queues them, and runs one turn at a time, so a turn waiting
//! on a model, a tool or a person never holds up a message in another chat. One queue for
//! every chat — what pots has — couples all of them to the slowest one.
//!
//! What a task does with the arrivals is [`Turns`], not this module: the gate, the store write
//! and the loop belong to the implementor. The hub owns only that the turns of one context
//! happen one at a time and that nothing handed to it is dropped. Arrivals that queue up
//! while a turn runs are handed over as one batch — the unread delta a turn carries — rather
//! than replayed as one turn each.
//!
//! The concurrency boundary is the context, and a channel's context is itself: one chat, one
//! transcript, one task. Another context is reachable by **reading** it — a tool call that
//! returns what was said there — never by binding two channels to one key.
//!
//! Not here yet: the messenger that produces arrivals (a platform connection, the address it
//! gives a message, the reply it can render), the gate that decides whether an arrival
//! deserves a turn at all, the append-only write that happens on arrival whether it does or
//! not, and the tool that reads another context.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// How many arrivals one context may have waiting before its messenger is made to wait.
pub const DEFAULT_CAPACITY: usize = 64;

/// The identity of a conversation: the string the loop and the store are keyed by, and the
/// A2A `contextId` every message in a channel carries — `discord:#1472633405316268043`,
/// `terminal:kaguya`.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContextId(Arc<str>);

impl ContextId {
    /// The context a channel writes into, as the messenger spells it.
    pub fn new(id: impl Into<Arc<str>>) -> Self {
        Self(id.into())
    }

    /// The id as the store and the wire take it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContextId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for ContextId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl From<&str> for ContextId {
    fn from(id: &str) -> Self {
        Self(id.into())
    }
}

impl From<String> for ContextId {
    fn from(id: String) -> Self {
        Self(id.into())
    }
}

/// One thing that arrived for a context: a message, a button, a timer, a child's answer.
#[derive(Debug, Clone)]
pub struct Arrival {
    /// The platform's id for it, when it has one: the dedupe key, so a retried send is the
    /// same arrival rather than a second turn.
    pub message_id: Option<String>,
    /// Who it is from, as an address such as `discord:@254542844197470209`. `None` for a
    /// timer, a routine or a bus message, which are the bot's own.
    pub person: Option<String>,
    /// What the turn is told, verbatim.
    pub text: String,
}

impl Arrival {
    /// An arrival that is only text: a timer's note, or a test's message.
    pub fn say(text: impl Into<String>) -> Self {
        Self {
            message_id: None,
            person: None,
            text: text.into(),
        }
    }

    /// The same arrival with the platform's id attached.
    pub fn identified(mut self, message_id: impl Into<String>) -> Self {
        self.message_id = Some(message_id.into());
        self
    }

    /// The same arrival with the person it came from.
    pub fn by(mut self, person: impl Into<String>) -> Self {
        self.person = Some(person.into());
        self
    }
}

/// Why a turn failed, as the turn wants it said in the log.
pub type TurnError = Box<dyn std::error::Error + Send + Sync>;

/// What a context's task does with its arrivals: run one turn.
#[async_trait]
pub trait Turns: Send + Sync + 'static {
    /// Run one turn for `context` with the arrivals that were waiting for it.
    ///
    /// The batch is never empty. It is everything that queued while the previous turn ran,
    /// which is the unread delta a turn carries, not one turn per message.
    ///
    /// An error ends nothing: it is logged, the context stays open, and the next arrival gets
    /// its own turn. A turn that cannot recover says so in what it returns rather than taking
    /// the channel down with it.
    async fn turn(&self, context: &ContextId, arrivals: &[Arrival]) -> Result<(), TurnError>;
}

/// The hub refusing an arrival.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The hub was shut down, so nothing handed to it would ever run.
    #[error("context `{context}` is closed: the hub was shut down")]
    Closed {
        /// Which context was refused.
        context: String,
    },
}

/// The contexts that are running, and the only way in.
pub struct Hub<T: Turns> {
    turns: Arc<T>,
    capacity: usize,
    contexts: Mutex<HashMap<ContextId, Running>>,
    closed: AtomicBool,
}

/// One context's task and the queue that feeds it.
struct Running {
    arrivals: mpsc::Sender<Arrival>,
    task: JoinHandle<()>,
}

impl<T: Turns> Hub<T> {
    /// A hub that starts a context's task the first time an arrival names it.
    pub fn new(turns: T) -> Self {
        Self::with_capacity(turns, DEFAULT_CAPACITY)
    }

    /// The same, with room for `capacity` waiting arrivals per context.
    pub fn with_capacity(turns: T, capacity: usize) -> Self {
        Self {
            turns: Arc::new(turns),
            capacity: capacity.max(1),
            contexts: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    /// How many contexts have a task now.
    pub fn running(&self) -> usize {
        self.contexts().len()
    }

    /// Hand one arrival to its context, starting that context's task if this is the first.
    ///
    /// Awaits room in the context's queue. That backpressure is the messenger's, and it is
    /// per context: a chat that is behind slows the connection that feeds it and nothing
    /// else. Answers [`Error::Closed`] once [`Hub::shutdown`] has been called.
    pub async fn deliver(
        &self,
        context: impl Into<ContextId>,
        arrival: Arrival,
    ) -> Result<(), Error> {
        let context = context.into();
        let mut arrival = arrival;
        for attempt in 0..2 {
            let arrivals = self.sender(&context)?;
            match arrivals.send(arrival).await {
                Ok(()) => return Ok(()),
                // The task is gone: a turn panicked, or a shutdown raced this call. Forget
                // the stale entry and try once more, which either starts a fresh task or
                // finds the hub closed.
                Err(error) => {
                    arrival = error.0;
                    self.forget(&context, &arrivals);
                    if attempt == 1 {
                        break;
                    }
                }
            }
        }
        Err(Error::Closed {
            context: context.to_string(),
        })
    }

    /// Close every context: drop its queue, let the turns already running finish, and wait.
    ///
    /// Arrivals already queued still run before their task ends. A turn that never returns
    /// holds this call forever, so a caller with a deadline wraps it in a timeout.
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let running: Vec<Running> = {
            let mut contexts = self.contexts();
            contexts.drain().map(|(_, running)| running).collect()
        };
        for Running { arrivals, task } in running {
            drop(arrivals);
            if task.await.is_err() {
                tracing::warn!("a context's task did not end cleanly");
            }
        }
    }

    /// The context's queue, starting its task if it has none.
    fn sender(&self, context: &ContextId) -> Result<mpsc::Sender<Arrival>, Error> {
        let mut contexts = self.contexts();
        if let Some(running) = contexts.get(context) {
            return Ok(running.arrivals.clone());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed {
                context: context.to_string(),
            });
        }
        let (arrivals, queue) = mpsc::channel(self.capacity);
        let task = tokio::spawn(serve(self.turns.clone(), context.clone(), queue));
        contexts.insert(
            context.clone(),
            Running {
                arrivals: arrivals.clone(),
                task,
            },
        );
        Ok(arrivals)
    }

    /// Drop the entry for `context` if it is still the one that fed `stale`.
    fn forget(&self, context: &ContextId, stale: &mpsc::Sender<Arrival>) {
        let mut contexts = self.contexts();
        if contexts
            .get(context)
            .is_some_and(|running| running.arrivals.same_channel(stale))
        {
            contexts.remove(context);
        }
    }

    /// The table, even if a turn panicked while holding it: nothing here half-writes it.
    fn contexts(&self) -> MutexGuard<'_, HashMap<ContextId, Running>> {
        self.contexts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// One context's task: take arrivals in order, run one turn at a time.
async fn serve<T: Turns>(turns: Arc<T>, context: ContextId, mut queue: mpsc::Receiver<Arrival>) {
    while let Some(first) = queue.recv().await {
        let mut arrivals = Vec::with_capacity(1);
        arrivals.push(first);
        while let Ok(next) = queue.try_recv() {
            arrivals.push(next);
        }
        if let Err(error) = turns.turn(&context, &arrivals).await {
            tracing::error!(
                context = %context,
                arrivals = arrivals.len(),
                error = %error,
                "a turn failed; the context stays open"
            );
        }
    }
    tracing::debug!(context = %context, "a context's task ended");
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use tokio::sync::Semaphore;
    use tokio::time::timeout;

    use super::*;

    /// What a test turn did, in order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Saw {
        Turn { context: String, texts: Vec<String> },
        Failed(String),
        Done(String),
    }

    /// A [`Turns`] that records, can hold a context's turns open, and can fail the first few.
    struct Scripted {
        saw: mpsc::UnboundedSender<Saw>,
        gate: Option<(String, Arc<Semaphore>)>,
        failures: AtomicUsize,
    }

    impl Scripted {
        fn new(saw: mpsc::UnboundedSender<Saw>) -> Self {
            Self {
                saw,
                gate: None,
                failures: AtomicUsize::new(0),
            }
        }

        /// Turns in this context wait for a permit on `gate` before they finish.
        fn gated(mut self, context: &str, gate: Arc<Semaphore>) -> Self {
            self.gate = Some((context.to_string(), gate));
            self
        }

        /// The first `count` turns fail, and the rest succeed.
        fn failing(self, count: usize) -> Self {
            self.failures.store(count, Ordering::Relaxed);
            self
        }
    }

    #[async_trait]
    impl Turns for Scripted {
        async fn turn(&self, context: &ContextId, arrivals: &[Arrival]) -> Result<(), TurnError> {
            let texts = arrivals.iter().map(|it| it.text.clone()).collect();
            let _ = self.saw.send(Saw::Turn {
                context: context.to_string(),
                texts,
            });
            if let Some((gated, gate)) = &self.gate
                && gated == context.as_str()
            {
                gate.acquire()
                    .await
                    .expect("the gate is never closed")
                    .forget();
            }
            let failed = self
                .failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if failed {
                let _ = self.saw.send(Saw::Failed(context.to_string()));
                return Err("a scripted failure".into());
            }
            let _ = self.saw.send(Saw::Done(context.to_string()));
            Ok(())
        }
    }

    /// The next thing a turn did, or a failure that names the turn that never came.
    async fn next(saw: &mut mpsc::UnboundedReceiver<Saw>) -> Saw {
        timeout(Duration::from_secs(5), saw.recv())
            .await
            .expect("a turn should have happened")
            .expect("the hub should still be open")
    }

    #[tokio::test]
    async fn a_blocked_context_does_not_hold_up_another() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("slow", gate.clone()));

        hub.deliver("slow", Arrival::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "slow".into(),
                texts: vec!["one".into()],
            }
        );

        // The other context answers while the first is still inside its turn.
        hub.deliver("fast", Arrival::say("two"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "fast".into(),
                texts: vec!["two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("fast".into()));

        gate.add_permits(1);
        assert_eq!(next(&mut saw).await, Saw::Done("slow".into()));
        assert_eq!(hub.running(), 2);

        hub.shutdown().await;
        assert_eq!(hub.running(), 0);
        assert!(hub.deliver("slow", Arrival::say("three")).await.is_err());
    }

    #[tokio::test]
    async fn arrivals_that_wait_become_one_turn() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("chat", gate.clone()));

        hub.deliver("chat", Arrival::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["one".into()],
            }
        );

        // Two more arrive while the first turn is still inside its gate: no second turn
        // starts, and the next one is handed both of them.
        hub.deliver("chat", Arrival::say("two")).await.unwrap();
        hub.deliver("chat", Arrival::say("three")).await.unwrap();
        gate.add_permits(2);

        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["two".into(), "three".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_leaves_the_context_open() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes).failing(1));

        hub.deliver("chat", Arrival::say("one"))
            .await
            .expect("a fresh hub accepts");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["one".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Failed("chat".into()));

        hub.deliver("chat", Arrival::say("two"))
            .await
            .expect("the context is still open");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        hub.shutdown().await;
    }
}
