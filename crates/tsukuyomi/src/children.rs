//! The same agent, started with a brief, working while this one talks.
//!
//! A child is not a thread: it has its own conversation, its own run and its own tools, and
//! it ends by answering. What it needs from this module:
//!
//! * **a cap** on how many run at once, shared by all of them, so a child that starts
//!   children cannot exhaust the machine;
//! * **a brief** — the first message, and the one that says who asked and where, because a
//!   child has no conversation to read;
//! * **a result** — its final answer, delivered as a wake to whoever started it, and, when
//!   nobody is running, to the bot itself, because a result that arrives nowhere is lost;
//! * **a stop** that ends it and everything it started.
//!
//! Each child is a conversation in the same store, so the machinery below is the one the
//! parent uses — which is why a child is cheap and why its work survives a restart.
//!
//! What runs today is the placeless half of that design: a brief-carrying
//! routine firing with no `place` to fork a task from starts one ephemeral
//! session ([`HubChildStarter`]) through the hub, as a fresh context with the
//! brief as its only arrival. A firing that has a place starts a durable task
//! instead (see `crate::tasks`) — forked from that place, named in the firing
//! row, its end waking the place — and imported `--child` routines
//! carry no place, which is the split `clock::Scheduler::fire_child` makes.
//! The session is minimal in context — no history, nothing carried over from
//! a previous firing — but not in capability: it runs the same agent with the
//! same tool surface as a normal turn, so its `send`/`react`/`call` tools post
//! to other channels and places *as the bot*, through the same platforms and
//! the same send recording a main turn's sends use. Its own final answer is
//! not posted anywhere: it is logged, and the firing settles at start;
//! anything that should reach a channel is sent explicitly by the session
//! while it lives. No `child` row is written for a session: it is ephemeral
//! by design, and its context key (`child:<routine>:<ulid>`) is its record.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;
#[cfg(test)]
use tokio::sync::oneshot;

use crate::channels::{ContextId, Inbox, Message};
use crate::clock::{ChildStarted, ChildStarter};

/// How many routine children may work at once, across every routine.
///
/// The `settings.maxChildren` of the bot these routines were imported from; tsukuyomi
/// has no such setting yet, so the starter carries the number rather than inventing a
/// config shape for one caller.
pub const DEFAULT_CAP: usize = 8;

/// Starts routine children as ephemeral sessions through the hub.
///
/// Each start gets a fresh context (`child:<routine>:<ulid>`), so no firing resumes
/// another firing's conversation: the checkpoint the driver writes is keyed by that
/// context and nothing ever arrives in it again. The brief arrives addressed, as a
/// timer's note does, and the turn that runs it is an ordinary turn of the shared
/// [`crate::agent::Agent`] — same model, same tools, same platforms — which is what
/// gives the session the bot's full send capability while it lives.
/// `crate::agent::Agent` is not named here because the starter only needs the hub's
/// [`Inbox`] door: one `ask`, one answer, nobody else waiting on it.
///
/// A routine whose child still works answers [`ChildStarted::Working`] with that
/// child's id, and the clock settles the firing as skipped. At the cap
/// a start is refused with the reason, and the clock settles the firing failing
/// with the reason in the log — loud rather than queued behind a session nobody
/// is watching.
pub struct HubChildStarter {
    inbox: Arc<dyn Inbox>,
    permits: Arc<Semaphore>,
    /// Routine name → the id of the child currently working for it. Shared
    /// with the spawned task that waits for a child's answer, so it can
    /// forget the child when the turn ends.
    working: Arc<Mutex<HashMap<String, String>>>,
}

impl HubChildStarter {
    /// A starter over `inbox` with [`DEFAULT_CAP`] sessions at once.
    pub fn new(inbox: Arc<dyn Inbox>) -> Self {
        Self::with_cap(inbox, DEFAULT_CAP)
    }

    /// The same, with room for `cap` sessions at once (at least one).
    pub fn with_cap(inbox: Arc<dyn Inbox>, cap: usize) -> Self {
        Self {
            inbox,
            permits: Arc::new(Semaphore::new(cap.max(1))),
            working: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Forget `child` for `routine`, if it is still the one registered: a later
    /// child of the same routine must not be evicted by an earlier one's end.
    fn settled(working: &Arc<Mutex<HashMap<String, String>>>, routine: &str, child: &str) {
        let mut working = lock(working);
        if working.get(routine).is_some_and(|id| id == child) {
            working.remove(routine);
        }
    }
}

#[async_trait::async_trait]
impl ChildStarter for HubChildStarter {
    async fn start(&self, routine: &str, brief: &str) -> Result<ChildStarted, String> {
        let child = format!("child:{}", crate::id());
        {
            let working = lock(&self.working);
            if let Some(existing) = working.get(routine) {
                return Ok(ChildStarted::Working(existing.clone()));
            }
        }
        let permit = Arc::clone(&self.permits)
            .try_acquire_owned()
            .map_err(|_| "routine children are already working (cap reached)".to_string())?;
        lock(&self.working).insert(routine.to_string(), child.clone());

        // A fresh context per firing, named for the child it belongs to: the
        // session neither continues a channel's conversation nor is continued
        // by the next firing.
        let context = ContextId::from(format!("child:{routine}:{}", crate::id()));
        let arrival = Message::say(session_brief(routine, brief));
        let asked = self.inbox.ask(context, arrival).await;
        let reply = match asked {
            Ok(reply) => reply,
            Err(error) => {
                Self::settled(&self.working, routine, &child);
                return Err(format!("the hub refused the child's arrival: {error}"));
            }
        };

        // The session runs beside the clock tick that started it: settling the
        // routine's run row must not wait on a model's turn. The permit and
        // the working entry live until the answer comes back, however the
        // turn ends — an answer, a failed turn, or a hub task that went away.
        let working = Arc::clone(&self.working);
        let routine_owned = routine.to_string();
        let child_owned = child.clone();
        tokio::spawn(async move {
            match reply.await {
                Ok(Ok(answer)) => {
                    tracing::info!(
                        routine = %routine_owned,
                        child = %child_owned,
                        answer_chars = answer.text.len(),
                        "a routine child finished"
                    );
                }
                Ok(Err(error)) => {
                    tracing::warn!(
                        routine = %routine_owned,
                        child = %child_owned,
                        %error,
                        "a routine child's turn failed"
                    );
                }
                Err(_) => {
                    tracing::warn!(
                        routine = %routine_owned,
                        child = %child_owned,
                        "a routine child's turn went away without an answer"
                    );
                }
            }
            HubChildStarter::settled(&working, &routine_owned, &child_owned);
            drop(permit);
        });
        Ok(ChildStarted::Started(child))
    }
}

/// `mutex`, poisoned or not: what it guards is a registry, not an invariant.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What a routine child's one arrival says: the brief, headed by the terms of
/// the session it runs in.
fn session_brief(routine: &str, brief: &str) -> String {
    format!(
        "You are an ephemeral child session started by the `{routine}` routine: a \
         fresh context with no history beyond this brief, and no next turn. You run \
         with the bot's full tool surface, including `send`, `react` and `call`: \
         anything that should reach a channel or a place is sent explicitly, as the \
         bot, while you work. Your final answer is your report back — it is logged \
         for the routine's run record, not posted anywhere.\n\n{brief}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::{Answer, Error as HubError, Watch};

    /// What one asked arrival looked like, and the slot that answers it.
    type Asked = (ContextId, Message, oneshot::Sender<crate::channels::Reply>);

    /// A hub door that records its arrivals and answers only when told to.
    struct Recording {
        asked: Arc<Mutex<Vec<Asked>>>,
    }

    #[async_trait::async_trait]
    impl Inbox for Recording {
        async fn ask(
            &self,
            context: ContextId,
            arrival: Message,
        ) -> Result<oneshot::Receiver<crate::channels::Reply>, HubError> {
            let (answer, reply) = oneshot::channel();
            lock(&self.asked).push((context, arrival, answer));
            Ok(reply)
        }

        async fn watch(
            &self,
            context: ContextId,
            _arrival: Message,
        ) -> Result<Watch, HubError> {
            Err(HubError::Closed {
                context: context.to_string(),
            })
        }

        async fn follow(
            &self,
            context: ContextId,
            _message_id: &str,
        ) -> Result<oneshot::Receiver<crate::channels::Reply>, HubError> {
            Err(HubError::Closed {
                context: context.to_string(),
            })
        }
    }

    fn recording() -> (Arc<Recording>, Vec<Asked>) {
        let recording = Arc::new(Recording {
            asked: Arc::new(Mutex::new(Vec::new())),
        });
        (recording.clone(), Vec::new())
    }

    #[tokio::test]
    async fn a_child_starts_in_a_fresh_context_with_the_brief() {
        let (recording, _) = recording();
        let starter: Arc<dyn ChildStarter> =
            Arc::new(HubChildStarter::new(recording.clone() as Arc<dyn Inbox>));
        let started = starter.start("look", "check the thing").await.expect("starts");
        let child = match &started {
            ChildStarted::Started(id) => id.clone(),
            ChildStarted::Working(id) => panic!("expected a start, got working {id}"),
        };
        // `child:<ulid>`: the shape the routine_run row's child link takes.
        assert!(child.starts_with("child:"), "{child}");
        assert_eq!(child.len(), "child:".len() + 26, "{child}");

        let asked = lock(&recording.asked);
        assert_eq!(asked.len(), 1);
        let (context, arrival, _) = &asked[0];
        assert!(
            context.as_str().starts_with("child:look:"),
            "{}",
            context.as_str()
        );
        assert!(arrival.addressed());
        let text = arrival.text();
        assert!(text.contains("check the thing"), "{text}");
        assert!(text.contains("`send`"), "{text}");
    }

    #[tokio::test]
    async fn a_second_firing_while_the_child_works_is_skipped() {
        let (recording, _) = recording();
        let starter: Arc<dyn ChildStarter> =
            Arc::new(HubChildStarter::new(recording.clone() as Arc<dyn Inbox>));
        let first = starter.start("look", "one").await.expect("starts");
        let second = starter.start("look", "two").await.expect("answered");
        let ChildStarted::Started(id) = &first else {
            panic!("the first firing starts its child: {first:?}");
        };
        assert_eq!(second, ChildStarted::Working(id.clone()), "the same child still works");
        assert_eq!(lock(&recording.asked).len(), 1, "no second session started");

        // Another routine is a different child.
        let other = starter.start("news-digest", "three").await.expect("starts");
        assert_ne!(first, other);

        // When the other child's answer comes back, its routine can start again.
        let answer = {
            let mut asked = lock(&recording.asked);
            let position = asked
                .iter()
                .position(|(context, _, _)| context.as_str().starts_with("child:news-digest:"))
                .expect("the other child was asked");
            asked.remove(position).2
        };
        let _ = answer.send(Ok(Arc::new(Answer::new("m", "done"))));
        for _ in 0..50 {
            tokio::task::yield_now().await;
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            if let Ok(ChildStarted::Started(_)) = starter.start("news-digest", "again").await {
                return;
            }
        }
        panic!("the finished child's routine never started again");
    }
}
