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
//! while a turn runs are offered to it first ([`Steer`]), as a person reads a correction that
//! came in while they were typing; what it does not take is handed over as one batch — the
//! unread delta a turn carries — rather than replayed as one turn each. A batch nobody
//! addressed can wait for people to stop ([`Debounce`]), so a burst is judged once.
//!
//! # Who is owed the answer
//!
//! An arrival handed over with [`Hub::ask`] is owed one: the turn that consumed it says what
//! the bot answered, and the reply slot resolves with that [`Answer`]. A batch is one turn,
//! so every waiter in it gets the *same* answer, with the same id — a surface that renders
//! answers keys them by that id and shows the one turn once, however many messages it
//! answered. [`Hub::deliver`] is the same arrival with nobody waiting: a timer's note, a
//! child's result.
//!
//! [`Hub::watch`] is an ask that also sees the turn as it happens: the [`Fragment`]s the model
//! produces — text, reasoning, tool-argument fragments — reach the watcher while the turn runs,
//! and then the same [`Answer`] every waiter gets. Watching changes what leaves early, never
//! what is answered or saved, and a turn with no watcher asks the model for a complete reply
//! exactly as before.
//!
//! The platform's `messageId` is the dedupe key. An arrival whose id the context already
//! answered gets that answer again and starts no turn; one whose id is already in the batch
//! being formed joins it. Only answers are remembered — a turn that failed leaves its ids
//! free, so a retry is a real retry — and only the last [`REMEMBERED`] of them, in memory.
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
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use std::collections::VecDeque;

use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
pub use tsukuyomi_core::{Delta, Fragment};

/// How many arrivals one context may have waiting before its messenger is made to wait.
pub const DEFAULT_CAPACITY: usize = 64;

/// How many answered `messageId`s a context remembers, for the dedupe.
pub const REMEMBERED: usize = 256;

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
    /// Whether it was meant for the bot: a DM, a mention, a click on its own component, or
    /// anything on a wire that is talking to the bot. A message it only overheard is not, and
    /// waits on the judge.
    pub addressed: bool,
    /// Tools the sender brings for the model to call itself, answered by the
    /// sender: advertised to this turn's run beside the agent's own, and
    /// never executed by the agent's host. Empty on every wire that brings
    /// no tools of its own.
    pub offered: Vec<tsukuyomi_core::ToolDef>,
    /// Results for tool calls a suspended run is waiting on, as
    /// `(call id, output text)`: answered into that run by call id when its
    /// turn resumes, as any executed tool's result is read. Empty unless
    /// the sender is answering calls earlier turns of its own presented.
    pub tool_answers: Vec<(String, String)>,
}

impl Arrival {
    /// An arrival that is only text: a timer's note, or a test's message.
    pub fn say(text: impl Into<String>) -> Self {
        Self {
            message_id: None,
            person: None,
            text: text.into(),
            addressed: true,
            offered: Vec::new(),
            tool_answers: Vec::new(),
        }
    }

    /// The same arrival, overheard rather than meant for the bot.
    pub fn overheard(mut self) -> Self {
        self.addressed = false;
        self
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

/// What one turn said: the bot's answer to every arrival in its batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// Minted once per turn, so every waiter in a batch holds the same id.
    pub message_id: String,
    /// What the model finally said. Empty when it chose to say nothing.
    pub text: String,
}

/// What a waiter is handed: the turn's answer, or why the turn failed.
///
/// The failure is a sentence and not the turn's error: it is shared by every waiter, and
/// what reaches a caller over a wire is the turn's business to word, not its internals.
pub type Reply = Result<Arc<Answer>, Arc<str>>;

/// Who is watching a turn's fragments: every waiter in its batch that asked to.
///
/// Empty for a turn nobody watches, which is how a turn knows to ask for a complete reply
/// rather than a stream. A watcher that hung up is skipped, never waited for: a slow or gone
/// client does not hold a turn.
#[derive(Debug, Default)]
pub struct Watchers(Vec<mpsc::UnboundedSender<Fragment>>);

impl Watchers {
    /// Nobody: the turn runs as it always did.
    pub fn none() -> Self {
        Self::default()
    }

    /// Whether anybody is watching.
    pub fn any(&self) -> bool {
        !self.0.is_empty()
    }

    /// Hand `fragment` to every watcher.
    pub fn emit(&self, fragment: Fragment) {
        if let Some((last, rest)) = self.0.split_last() {
            for watcher in rest {
                let _ = watcher.send(fragment.clone());
            }
            let _ = last.send(fragment);
        }
    }
}

/// A watched arrival: the turn's fragments as they come, then its answer.
///
/// `fragments` ends when the turn does — its sender is dropped before `reply` is sent — so a
/// reader drains it and then awaits the answer. An arrival that is answered from the dedupe
/// gets no fragments at all, only the answer it was given before.
#[derive(Debug)]
pub struct Watch {
    /// The turn's fragments, in the order the model produced them.
    pub fragments: mpsc::UnboundedReceiver<Fragment>,
    /// The answer, as [`Hub::ask`] hands it.
    pub reply: oneshot::Receiver<Reply>,
}

/// What a context's task does with its arrivals: run one turn.
///
/// The return type is written out rather than left as `async fn` for one reason: the
/// future has to be `Send` so the hub can spawn it, and an `async fn` in a trait promises
/// nothing about auto traits. Implementations still write `async fn`; only the trait method
/// spells the bound.
pub trait Turns: Send + Sync + 'static {
    /// Run one turn for `context` with the arrivals that were waiting for it, and say what
    /// the bot answered.
    ///
    /// The batch is never empty. It is everything that queued while the previous turn ran,
    /// which is the unread delta a turn carries, not one turn per message. `watchers` are
    /// the waiters that asked to see the turn as it happens; a turn hands them its fragments
    /// and answers the same either way.
    ///
    /// An error ends nothing: it is logged, the context stays open, and the next arrival gets
    /// its own turn. A turn that cannot recover says so in what it returns rather than taking
    /// the channel down with it.
    ///
    /// `steer` holds what arrives while the turn runs; a turn that can read it mid-way takes
    /// it ([`Steer::take`]), and what it leaves is the next batch.
    fn turn(
        &self,
        context: &ContextId,
        arrivals: &[Arrival],
        watchers: &Watchers,
        steer: &Steer,
    ) -> impl Future<Output = Result<String, TurnError>> + Send;

    /// Compact `context`'s conversation now, between turns: summarize the span
    /// before the kept tail and record it, so the next turn reads summary +
    /// recent entries. The manual trigger beside the automatic one a turn
    /// applies before it starts.
    ///
    /// The default refuses: a `Turns` that cannot compact says so, and the
    /// caller reports the refusal rather than a compaction that never ran.
    fn compact(
        &self,
        context: &ContextId,
    ) -> impl Future<Output = Result<tsukuyomi_core::Compacted, CompactError>> + Send {
        let _ = context;
        std::future::ready(Err(CompactError::Failed(
            "this agent cannot compact conversations".to_string(),
        )))
    }

    /// Cancel `context`: the turn in flight, when there is one, stops at its
    /// next boundary and settles rather than leaving its run for the next
    /// arrival to resume; with no turn running, a checkpointed run left
    /// waiting is cleared. Answers whether anything was cancelled. The
    /// default cancels nothing, for turns that cannot be stopped.
    fn cancel(&self, context: &ContextId) -> impl Future<Output = bool> + Send {
        let _ = context;
        std::future::ready(false)
    }
}

/// A manual compaction that did not happen, and which kind of refusal it was:
/// a turn in flight (the caller may retry when it ends) or a failure (the
/// summarizer or the store said no, and the old context stands untouched).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CompactError {
    /// A turn is in flight for the conversation, so compacting across it is refused.
    #[error("compaction refused: {0}")]
    Busy(String),
    /// The compaction was attempted and failed, or this agent cannot compact.
    #[error("compaction failed: {0}")]
    Failed(String),
}

/// The door into the contexts, as a wire sees it: hand an arrival over and be owed its answer.
///
/// [`Hub`] is the implementation; the trait exists so a wire holds `Arc<dyn Inbox>` and not a
/// `Hub<T>`, which keeps the turn's type out of every platform that carries a wire.
#[async_trait]
pub trait Inbox: Send + Sync + 'static {
    /// [`Hub::ask`].
    async fn ask(
        &self,
        context: ContextId,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, Error>;

    /// [`Hub::watch`].
    async fn watch(&self, context: ContextId, arrival: Arrival) -> Result<Watch, Error>;

    /// [`Hub::follow`].
    async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error>;

    /// [`Hub::compact`]. The default refuses, for the doors that only ever
    /// carry arrivals and have no agent behind them worth asking.
    async fn compact(
        &self,
        context: ContextId,
    ) -> Result<tsukuyomi_core::Compacted, CompactError> {
        let _ = context;
        Err(CompactError::Failed(
            "this door cannot compact conversations".to_string(),
        ))
    }

    /// [`Hub::cancel`]. The default cancels nothing, for doors with no turn
    /// of their own to stop.
    async fn cancel(&self, context: ContextId) -> bool {
        let _ = context;
        false
    }
}

#[async_trait]
impl<T: Turns> Inbox for Hub<T> {
    async fn ask(
        &self,
        context: ContextId,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        Hub::ask(self, context, arrival).await
    }

    async fn watch(&self, context: ContextId, arrival: Arrival) -> Result<Watch, Error> {
        Hub::watch(self, context, arrival).await
    }

    async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        Hub::follow(self, context, message_id).await
    }

    async fn compact(
        &self,
        context: ContextId,
    ) -> Result<tsukuyomi_core::Compacted, CompactError> {
        Hub::compact(self, &context).await
    }

    async fn cancel(&self, context: ContextId) -> bool {
        Hub::cancel(self, &context).await
    }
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
    debounce: Option<Debounce>,
    contexts: Mutex<HashMap<ContextId, Running>>,
    closed: AtomicBool,
}

/// Waiters following an id by the hand-over another door carries.
type Following = HashMap<String, Vec<oneshot::Sender<Reply>>>;

/// The last [`REMEMBERED`] answers of a context, by message id.
type Answered = VecDeque<(String, Arc<Answer>)>;

/// One context's task and the queue that feeds it.
struct Running {
    arrivals: mpsc::Sender<Pending>,
    task: JoinHandle<()>,
    /// Waiters following an id whose arrival another hand-over will carry
    /// (the bus consumer): registered here, resolved by the context task
    /// alongside the turn's own waiters. See [`Hub::follow`].
    followers: Arc<Mutex<Following>>,
    /// The last [`REMEMBERED`] answered ids, shared with `follow` so a
    /// repeat send of an already-answered id resolves at once instead of
    /// waiting for a hand-over that (on the bus path) a settled row will
    /// never make again.
    answered: Arc<Mutex<Answered>>,
    /// The steer of the turn running now, when one is: what [`Hub::cancel`]
    /// flags, so the running turn stops at its next boundary. `None`
    /// between turns, when there is nothing live to flag.
    steer: Arc<Mutex<Option<Arc<Steer>>>>,
}

/// An arrival in a context's queue, and whoever is waiting for its answer or watching its turn.
struct Pending {
    arrival: Arrival,
    reply: Option<oneshot::Sender<Reply>>,
    watcher: Option<mpsc::UnboundedSender<Fragment>>,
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
            debounce: None,
            contexts: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    /// The same hub, letting a batch nobody addressed wait as `debounce` says before its turn.
    pub fn with_debounce(mut self, debounce: Debounce) -> Self {
        self.debounce = Some(debounce);
        self
    }

    /// Compact `context`'s conversation between turns, through the same
    /// agent that runs its turns: the run store refuses while a turn is in
    /// flight, so this never folds a span a running turn is reading.
    pub async fn compact(
        &self,
        context: &ContextId,
    ) -> Result<tsukuyomi_core::Compacted, CompactError> {
        self.turns.compact(context).await
    }

    /// Cancel `context`'s turn: flag the running turn's steer, when one is
    /// running, so it stops at its next boundary; otherwise ask the turns
    /// to clear a run left checkpointed and waiting. Answers whether a
    /// live turn was flagged — when it was not, whatever was settled was
    /// settled by the turns themselves, and the caller settles its own
    /// record of the cancelled turn.
    pub async fn cancel(&self, context: &ContextId) -> bool {
        let steer = {
            let contexts = self.contexts();
            contexts.get(context).and_then(|running| {
                running
                    .steer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
            })
        };
        if let Some(steer) = steer {
            steer.cancel();
            return true;
        }
        self.turns.cancel(context).await
    }

    /// How many contexts have a task now.
    pub fn running(&self) -> usize {
        self.contexts().len()
    }

    /// Hand one arrival to its context, starting that context's task if this is the first.
    ///
    /// Nobody waits for the answer: what the turn says is the turn's to deliver. Awaits room
    /// in the context's queue. That backpressure is the messenger's, and it is per context: a
    /// chat that is behind slows the connection that feeds it and nothing else. Answers
    /// [`Error::Closed`] once [`Hub::shutdown`] has been called.
    pub async fn deliver(
        &self,
        context: impl Into<ContextId>,
        arrival: Arrival,
    ) -> Result<(), Error> {
        self.enqueue(
            context.into(),
            Pending {
                arrival,
                reply: None,
                watcher: None,
            },
        )
        .await
    }

    /// Hand one arrival to its context and be owed the answer.
    ///
    /// The returned slot resolves when the turn that consumed the arrival ends. A slot whose
    /// sender is dropped without a reply means the context's task ended under it — a turn
    /// panicked — and is the caller's to report.
    pub async fn ask(
        &self,
        context: impl Into<ContextId>,
        arrival: Arrival,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        let (reply, answer) = oneshot::channel();
        self.enqueue(
            context.into(),
            Pending {
                arrival,
                reply: Some(reply),
                watcher: None,
            },
        )
        .await?;
        Ok(answer)
    }

    /// Follow `message_id` in `context` without handing anything over: the
    /// slot resolves with the answer of the turn that carries that id,
    /// however it was handed over (on a bus wire the consumer is the
    /// hand-over — see [`crate::ingress`]). Registered before that
    /// hand-over arrives, it is resolved beside the turn's own waiters.
    ///
    /// The wire follows, then publishes — registration before the arrival
    /// exists is the guarantee: the context task resolves registered
    /// followers beside the turn that carries their id (in-batch, from
    /// the answered cache, or on steer), so a follow-first waiter can
    /// never miss its turn. A repeat follow of an already-answered id
    /// resolves at once from the shared answered cache (the task keeps
    /// it in step), so neither order can hang.
    pub async fn follow(
        &self,
        context: ContextId,
        message_id: &str,
    ) -> Result<oneshot::Receiver<Reply>, Error> {
        // One path for both branches (task running or just started):
        // cache-check and registration under the followers lock, in that
        // order, so serve's publish+drain (same lock) can never slip
        // between them and strand this waiter.
        let (reply, answer) = oneshot::channel();
        let running = {
            let contexts = self.contexts();
            contexts.get(&context).map(|running| {
                (
                    Arc::clone(&running.followers),
                    Arc::clone(&running.answered),
                )
            })
        };
        let (followers, answered) = match running {
            Some(pair) => pair,
            None => {
                if self.closed.load(Ordering::Acquire) {
                    return Err(Error::Closed {
                        context: context.to_string(),
                    });
                }
                // No task yet: start one (it idles until the consumer's
                // hand-over), then take its maps.
                let _ = self.sender(&context)?;
                let contexts = self.contexts();
                let Some(running) = contexts.get(&context) else {
                    return Err(Error::Closed {
                        context: context.to_string(),
                    });
                };
                (
                    Arc::clone(&running.followers),
                    Arc::clone(&running.answered),
                )
            }
        };
        // The one lock order, followers then answered, held by both
        // follow (here) and serve's publish+drain: cache-check and
        // registration are atomic against publish and drain, so no
        // interleaving strands a waiter.
        let mut waiting = followers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let cached = answered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .rev()
            .find(|(seen, _)| seen == message_id)
            .map(|(_, answer)| Arc::clone(answer));
        if let Some(cached_answer) = cached {
            let _ = reply.send(Ok(Arc::clone(&cached_answer)));
            return Ok(answer);
        }
        waiting
            .entry(message_id.to_string())
            .or_default()
            .push(reply);
        Ok(answer)
    }
    /// [`Hub::ask`], and watch the turn as it happens.
    ///
    /// The turn that consumes the arrival streams its model calls and hands every fragment
    /// over as it is produced; it settles and answers exactly as an asked turn does. If the
    /// batch has other waiters, they get the same answer, and a turn with one watcher streams
    /// for everyone who asked to watch it.
    pub async fn watch(
        &self,
        context: impl Into<ContextId>,
        arrival: Arrival,
    ) -> Result<Watch, Error> {
        let (reply, answer) = oneshot::channel();
        let (watcher, fragments) = mpsc::unbounded_channel();
        self.enqueue(
            context.into(),
            Pending {
                arrival,
                reply: Some(reply),
                watcher: Some(watcher),
            },
        )
        .await?;
        Ok(Watch {
            fragments,
            reply: answer,
        })
    }

    /// Put `pending` in its context's queue.
    async fn enqueue(&self, context: ContextId, pending: Pending) -> Result<(), Error> {
        let mut pending = pending;
        for attempt in 0..2 {
            let arrivals = self.sender(&context)?;
            match arrivals.send(pending).await {
                Ok(()) => return Ok(()),
                // The task is gone: a turn panicked, or a shutdown raced this call. Forget
                // the stale entry and try once more, which either starts a fresh task or
                // finds the hub closed.
                Err(error) => {
                    pending = error.0;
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
        for Running { arrivals, task, .. } in running {
            drop(arrivals);
            if task.await.is_err() {
                tracing::warn!("a context's task did not end cleanly");
            }
        }
    }

    /// The context's queue, starting its task if it has none.
    fn sender(&self, context: &ContextId) -> Result<mpsc::Sender<Pending>, Error> {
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
        let followers = Arc::new(Mutex::new(HashMap::new()));
        let answered = Arc::new(Mutex::new(VecDeque::new()));
        let steer_slot = Arc::new(Mutex::new(None));
        let task = tokio::spawn(serve(
            self.turns.clone(),
            context.clone(),
            queue,
            self.debounce,
            Arc::clone(&followers),
            Arc::clone(&answered),
            Arc::clone(&steer_slot),
        ));
        contexts.insert(
            context.clone(),
            Running {
                arrivals: arrivals.clone(),
                task,
                followers,
                answered,
                steer: steer_slot,
            },
        );
        Ok(arrivals)
    }

    /// Drop the entry for `context` if it is still the one that fed `stale`.
    fn forget(&self, context: &ContextId, stale: &mpsc::Sender<Pending>) {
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

/// How long a context waits for people to stop before it hands a batch over, as pots' waker.
///
/// A batch with nothing addressed to the bot waits until `quiet` has passed with no new
/// arrival, and never longer than `most` after its first. An addressed arrival ends the wait
/// at once: a mention or a DM is answered now, with whatever came before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Debounce {
    /// The quiet after the last arrival that ends the wait.
    pub quiet: Duration,
    /// The longest a batch waits after its first arrival.
    pub most: Duration,
}

impl Debounce {
    /// The shape of a chat burst: three seconds of quiet ends it, and twenty seconds after
    /// its first message caps it, so a room that never stops talking is still answered.
    pub const CHAT: Self = Self {
        quiet: Duration::from_secs(3),
        most: Duration::from_secs(20),
    };
}

/// What arrived in a context while its turn ran, for that turn to take.
///
/// A turn takes it when it can read it — between two model calls, with a tool batch's
/// results — and those arrivals are then part of the turn: their waiters get its answer. What
/// the turn did not take is the next batch, as before. An arrival somebody is watching waits
/// for a turn of its own, whose fragments it can see from the start.
#[derive(Default)]
pub struct Steer(Mutex<Steering>);

#[derive(Default)]
struct Steering {
    waiting: Vec<Pending>,
    taken: Vec<Pending>,
    /// The turn was cancelled from outside: the running turn reads it at
    /// its next boundary and settles rather than driving on.
    cancelled: AtomicBool,
}

impl Steer {
    /// Nothing to take: for a turn run outside a hub.
    pub fn none() -> Self {
        Self::default()
    }

    /// The arrivals waiting now, which join the running turn.
    pub fn take(&self) -> Vec<Arrival> {
        let mut steering = self.lock();
        let (taken, watched): (Vec<Pending>, Vec<Pending>) = std::mem::take(&mut steering.waiting)
            .into_iter()
            .partition(|pending| pending.watcher.is_none());
        steering.waiting = watched;
        let arrivals = taken
            .iter()
            .map(|pending| pending.arrival.clone())
            .collect();
        steering.taken.extend(taken);
        arrivals
    }

    /// Cancel the turn reading this steer, when it reads it next.
    pub fn cancel(&self) {
        self.lock().cancelled.store(true, Ordering::SeqCst);
    }

    /// Whether the turn reading this steer was cancelled from outside.
    pub fn is_cancelled(&self) -> bool {
        self.lock().cancelled.load(Ordering::SeqCst)
    }

    fn push(&self, pending: Pending) {
        self.lock().waiting.push(pending);
    }

    fn into_parts(&self) -> (Vec<Pending>, Vec<Pending>) {
        let mut steering = self.lock();
        (
            std::mem::take(&mut steering.taken),
            std::mem::take(&mut steering.waiting),
        )
    }

    fn lock(&self) -> MutexGuard<'_, Steering> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// One context's task: take arrivals in order, run one turn at a time, answer the waiters.
async fn serve<T: Turns>(
    turns: Arc<T>,
    context: ContextId,
    mut queue: mpsc::Receiver<Pending>,
    debounce: Option<Debounce>,
    followers: Arc<Mutex<Following>>,
    answered_cache: Arc<Mutex<Answered>>,
    steer_slot: Arc<Mutex<Option<Arc<Steer>>>>,
) {
    // The answered cache is shared with `Hub::follow` (see Running):
    // follow checks it at registration, this task maintains it.
    let mut answered: VecDeque<(String, Arc<Answer>)> = VecDeque::new();
    // What arrived during the last turn and was not taken by it: the next batch's start.
    let mut carried: Vec<Pending> = Vec::new();
    let mut open = true;
    loop {
        let mut batch = std::mem::take(&mut carried);
        if batch.is_empty() {
            match queue.recv().await {
                Some(first) => batch.push(first),
                None => break,
            }
        }
        while let Ok(next) = queue.try_recv() {
            batch.push(next);
        }
        if let Some(debounce) = debounce {
            let started = tokio::time::Instant::now();
            let latest = started + debounce.most;
            while open && !batch.iter().any(|pending| pending.arrival.addressed) {
                let until = (tokio::time::Instant::now() + debounce.quiet).min(latest);
                match tokio::time::timeout_at(until, queue.recv()).await {
                    Ok(Some(next)) => batch.push(next),
                    Ok(None) => open = false,
                    Err(_) => break,
                }
            }
        }

        let mut arrivals = Vec::with_capacity(batch.len());
        let mut waiters = Vec::new();
        let mut watchers = Watchers::none();
        let mut ids: Vec<String> = Vec::new();
        for Pending {
            arrival,
            reply,
            watcher,
        } in batch
        {
            if let Some(id) = arrival.message_id.as_deref() {
                // Already answered: the same answer again, and no turn — so nothing to watch,
                // and the watcher's stream ends empty when it is dropped here.
                if let Some((_, answer)) = answered.iter().find(|(seen, _)| seen == id) {
                    if let Some(reply) = reply {
                        let _ = reply.send(Ok(Arc::clone(answer)));
                    }
                    {
                        let mut waiting = followers
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if let Some(slots) = waiting.remove(id) {
                            drop(waiting);
                            for slot in slots {
                                let _ = slot.send(Ok(Arc::clone(answer)));
                            }
                        }
                    }
                    continue;
                }
                // Already in this batch: one more waiter on the same turn.
                if ids.iter().any(|seen| seen == id) {
                    waiters.extend(reply);
                    watchers.0.extend(watcher);
                    continue;
                }
                ids.push(id.to_string());
            }
            waiters.extend(reply);
            watchers.0.extend(watcher);
            arrivals.push(arrival);
        }
        {
            // Followers of ids in this batch: the wire that published and
            // waits on the consumer's hand-over joins this turn.
            let mut waiting = followers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for id in &ids {
                if let Some(slots) = waiting.remove(id) {
                    waiters.extend(slots);
                }
            }
        }
        if arrivals.is_empty() {
            if open {
                continue;
            }
            break;
        }

        // While the turn runs, what arrives is offered to it rather than left in the queue.
        // The slot names this turn's steer for `Hub::cancel` while it runs,
        // and is cleared the moment it settles, so a cancel between turns
        // never flags a steer nobody is reading.
        let steer = Arc::new(Steer::default());
        {
            let mut slot = steer_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = Some(Arc::clone(&steer));
        }
        let turn = {
            let running = turns.turn(&context, &arrivals, &watchers, &steer);
            tokio::pin!(running);
            loop {
                tokio::select! {
                    turn = &mut running => break turn,
                    next = queue.recv(), if open => match next {
                        Some(next) => steer.push(next),
                        None => open = false,
                    },
                }
            }
        };
        {
            let mut slot = steer_slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *slot = None;
        }
        // The fragments end before the answer is sent, so a watcher that drains them and then
        // awaits its reply never waits on a stream nobody will close.
        drop(watchers);
        let (taken, left) = steer.into_parts();
        carried = left;
        for Pending { arrival, reply, .. } in taken {
            if let Some(id) = &arrival.message_id {
                let mut waiting = followers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(slots) = waiting.remove(id) {
                    waiters.extend(slots);
                }
            }
            waiters.extend(reply);
            ids.extend(arrival.message_id);
        }
        let reply: Reply = match turn {
            Ok(text) => Ok(Arc::new(Answer {
                message_id: crate::id().to_string(),
                text,
            })),
            Err(error) => {
                tracing::error!(
                    context = %context,
                    arrivals = arrivals.len(),
                    error = %error,
                    "a turn failed; the context stays open"
                );
                Err(Arc::from("the turn failed; the context is still open"))
            }
        };
        for waiter in waiters {
            // A waiter that hung up is not a failure: the answer is still the turn's.
            let _ = waiter.send(reply.clone());
        }
        if let Ok(answer) = &reply {
            for id in &ids {
                answered.push_back((id.clone(), Arc::clone(answer)));
                if answered.len() > REMEMBERED {
                    answered.pop_front();
                }
            }
            // Publish + drain under the followers lock (order: followers,
            // then answered — the same order `follow` registers in), so a
            // follow can never check a stale cache, register, and miss
            // this drain: it either registers before the drain (resolved
            // here) or after the publish (sees the cache and resolves at
            // once).
            {
                let mut waiting = followers
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Ok(mut shared) = answered_cache
                    .lock()
                    .map_err(|poisoned| poisoned.into_inner())
                {
                    *shared = answered.clone();
                }
                let mut drained: Vec<oneshot::Sender<Reply>> = Vec::new();
                for id in &ids {
                    if let Some(slots) = waiting.remove(id) {
                        drained.extend(slots);
                    }
                }
                // Also resolve any follower of an id this turn answered
                // that arrived via steer (already drained above beside
                // the waiters) — the cache publish covers the rest.
                drop(waiting);
                for slot in drained {
                    let _ = slot.send(reply.clone());
                }
            }
        }
        if !open && carried.is_empty() {
            break;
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

    impl Turns for Scripted {
        async fn turn(
            &self,
            context: &ContextId,
            arrivals: &[Arrival],
            watchers: &Watchers,
            _steer: &Steer,
        ) -> Result<String, TurnError> {
            let texts: Vec<String> = arrivals.iter().map(|it| it.text.clone()).collect();
            let answer = format!("{context} heard {}", texts.join(" + "));
            // Watched, the answer leaves in two fragments before the turn returns it.
            if watchers.any() {
                let (head, tail) = answer.split_at(answer.len() / 2);
                for piece in [head, tail] {
                    watchers.emit(Fragment {
                        call: 1,
                        delta: Delta::Text(piece.to_string()),
                    });
                }
            }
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
            Ok(answer)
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
    async fn overheard_arrivals_wait_for_quiet_and_a_mention_ends_the_wait() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes)).with_debounce(Debounce {
            quiet: Duration::from_millis(200),
            most: Duration::from_secs(4),
        });
        hub.deliver("room", Arrival::say("one").overheard())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        hub.deliver("room", Arrival::say("two").overheard())
            .await
            .unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "room".into(),
                texts: vec!["one".into(), "two".into()],
            }
        );
        assert_eq!(next(&mut saw).await, Saw::Done("room".into()));

        // A mention does not wait out the quiet: it goes now, with what came before it.
        let long = Hub::new(Scripted::new({
            let (notes, rest) = mpsc::unbounded_channel();
            saw = rest;
            notes
        }))
        .with_debounce(Debounce {
            quiet: Duration::from_secs(30),
            most: Duration::from_secs(60),
        });
        long.deliver("room", Arrival::say("chatter").overheard())
            .await
            .unwrap();
        long.deliver("room", Arrival::say("@bot hi")).await.unwrap();
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "room".into(),
                texts: vec!["chatter".into(), "@bot hi".into()],
            }
        );
        hub.shutdown().await;
    }

    /// Takes what arrived meanwhile once its gate opens, and answers with all of it.
    struct Steered {
        gate: Arc<Semaphore>,
    }

    impl Turns for Steered {
        async fn turn(
            &self,
            _: &ContextId,
            arrivals: &[Arrival],
            _: &Watchers,
            steer: &Steer,
        ) -> Result<String, TurnError> {
            self.gate.acquire().await.expect("never closed").forget();
            let mut texts: Vec<String> = arrivals.iter().map(|it| it.text.clone()).collect();
            texts.extend(steer.take().into_iter().map(|it| it.text));
            Ok(texts.join(" + "))
        }
    }

    #[tokio::test]
    async fn what_arrives_during_a_turn_can_join_it_and_shares_its_answer() {
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Steered { gate: gate.clone() });
        let first = hub
            .ask("room", Arrival::say("deploy it").identified("m1"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = hub
            .ask("room", Arrival::say("the staging one").identified("m2"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.add_permits(1);
        let first = timeout(Duration::from_secs(5), first)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let second = timeout(Duration::from_secs(5), second)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.text, "deploy it + the staging one");
        assert_eq!(first.message_id, second.message_id);
        hub.shutdown().await;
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

    /// The reply a slot resolved to, or a failure that names the slot that never did.
    async fn answered(slot: oneshot::Receiver<Reply>) -> Reply {
        timeout(Duration::from_secs(5), slot)
            .await
            .expect("the turn should have answered")
            .expect("the context's task should still be there")
    }

    #[tokio::test]
    async fn an_asked_arrival_is_answered_by_its_turn() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let slot = hub
            .ask("chat", Arrival::say("hello").identified("m1"))
            .await
            .expect("a fresh hub accepts");
        let answer = answered(slot).await.expect("the turn succeeded");
        assert_eq!(answer.text, "chat heard hello");
        assert!(!answer.message_id.is_empty());

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_batch_answers_every_waiter_with_one_answer() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hub = Hub::new(Scripted::new(notes).gated("chat", gate.clone()));

        let first = hub.ask("chat", Arrival::say("one")).await.unwrap();
        next(&mut saw).await;
        // Both wait behind the first turn, so they are one batch and one turn.
        let second = hub.ask("chat", Arrival::say("two")).await.unwrap();
        let third = hub.ask("chat", Arrival::say("three")).await.unwrap();
        gate.add_permits(2);

        let first = answered(first).await.expect("the first turn");
        let second = answered(second).await.expect("the batch");
        let third = answered(third).await.expect("the batch");
        assert_eq!(first.text, "chat heard one");
        assert_eq!(second.text, "chat heard two + three");
        assert_eq!(second.message_id, third.message_id, "one turn, one answer");
        assert_ne!(first.message_id, second.message_id);

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_message_id_already_answered_starts_no_second_turn() {
        let (notes, mut saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let first = hub
            .ask("chat", Arrival::say("hello").identified("m1"))
            .await
            .unwrap();
        let first = answered(first).await.expect("the turn");
        assert!(matches!(next(&mut saw).await, Saw::Turn { .. }));
        assert_eq!(next(&mut saw).await, Saw::Done("chat".into()));

        // The retry, then something new: only the new one is a turn.
        let retry = hub
            .ask("chat", Arrival::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(answered(retry).await.expect("the cached answer"), first);
        let fresh = hub
            .ask("chat", Arrival::say("again").identified("m2"))
            .await
            .unwrap();
        answered(fresh).await.expect("a new turn");
        assert_eq!(
            next(&mut saw).await,
            Saw::Turn {
                context: "chat".into(),
                texts: vec!["again".into()],
            },
            "the retry was not handed to a turn"
        );

        hub.shutdown().await;
    }

    /// Every fragment a watch was handed, once its turn is over.
    async fn drained(fragments: &mut mpsc::UnboundedReceiver<Fragment>) -> String {
        let mut text = String::new();
        while let Some(fragment) = timeout(Duration::from_secs(5), fragments.recv())
            .await
            .expect("the turn should have ended its fragments")
        {
            if let Delta::Text(piece) = fragment.delta {
                text.push_str(&piece);
            }
        }
        text
    }

    #[tokio::test]
    async fn a_watcher_sees_the_fragments_then_the_same_answer() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes));

        let mut watch = hub
            .watch("chat", Arrival::say("hello").identified("m1"))
            .await
            .expect("a fresh hub accepts");
        let streamed = drained(&mut watch.fragments).await;
        let answer = answered(watch.reply).await.expect("the turn succeeded");
        assert_eq!(streamed, answer.text, "the fragments add up to the answer");

        // The same id again is answered from the dedupe: no turn, so nothing streams.
        let mut again = hub
            .watch("chat", Arrival::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(drained(&mut again.fragments).await, "");
        assert_eq!(
            answered(again.reply).await.expect("the cached answer"),
            answer
        );

        // Asked rather than watched, the turn is not streamed and answers the same way.
        let asked = hub.ask("chat", Arrival::say("plain")).await.unwrap();
        assert_eq!(
            answered(asked).await.expect("the turn").text,
            "chat heard plain"
        );

        hub.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_turn_tells_its_waiters_and_forgets_their_ids() {
        let (notes, _saw) = mpsc::unbounded_channel();
        let hub = Hub::new(Scripted::new(notes).failing(1));

        let failed = hub
            .ask("chat", Arrival::say("hello").identified("m1"))
            .await
            .unwrap();
        assert!(answered(failed).await.is_err());
        // The same id again is a real retry, not a remembered failure.
        let retried = hub
            .ask("chat", Arrival::say("hello").identified("m1"))
            .await
            .unwrap();
        assert_eq!(
            answered(retried).await.expect("the retry ran").text,
            "chat heard hello"
        );

        hub.shutdown().await;
    }
}
