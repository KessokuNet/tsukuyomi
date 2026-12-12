//! One turn, for one context: a batch of arrivals in, an answer out.
//!
//! The middle between the shard and the loop. [`crate::channels`] decides *when* a context
//! runs and hands over everything that waited; [`tsukuyomi_core::Driver`] decides *what* a
//! run does, stepping rig's `AgentRun` and checkpointing it where it may be written down.
//! Neither of them knows the other exists, and this module is the join:
//!
//! 1. the batch becomes one message — the unread delta, with who said what — not one turn
//!    per arrival;
//! 2. the driver runs to `Done`, resuming whatever checkpoint the conversation has — and,
//!    when a waiter watches the turn, streaming each model call's fragments to it;
//! 3. what the model finally said is the turn's answer, returned to the hub, which hands it to
//!    whoever asked — over A2A, that is the `Message` the `message/send` resolves with.
//!
//! Before any of that, the gate: a batch with nothing in it addressed to the bot — every
//! message only overheard in a channel — goes to the [`Judge`] when there is one, with the
//! channel's last messages around it. A batch the judge declines runs no turn; its messages
//! wait as unread and go to the next turn that does run, as a person catching up reads what
//! they did not answer. A judge that fails wakes the bot rather than swallowing the message.
//! What arrives while a turn works skips the gate and joins that turn at its next tool batch.
//! What the judge answered is kept per message in the store when there is one, so a message
//! judged before — delivered again, or still unread after a restart — is not paid for twice.
//! What the store says bears on a batch is put into its prompt before the run ([`Recall`]),
//! and what the bot answered is read back after it when `[memory].extract` names a model
//! ([`Extractor`]).
//!
//! Concurrency is inherited, not managed here: one `Agent` is shared by every context's task.
//! The run and the transcript are keyed by the context id in the store, which is why two chats
//! can run at once through one `Agent`. What the gate keeps — a channel's last messages and
//! its unread ones are held as rows (0016) mirrored beside the in-memory hold, so a restart finds them again
//! (docs/parity.md, "Ingress").

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use chrono::Utc;

use rig_agent::run::RunSpec;
use rig_core::completion::Document;
use tsukuyomi_core::{
    ContextBudget, Driver, Fragment, Model, RunConfig, RunStore, Stop, ToolDef, ToolHost,
};
use tsukuyomi_store::{Held, Memories};
use tsukuyomi_store::verdict::Kept;

use crate::channels::{Arrival, ContextId, Steer, TurnError, Turns, Watchers};
use crate::judge::{Judge, Line, Verdict};
use crate::prompt::Prompt;
use crate::recall::Recall;

/// How many of a channel's last messages the judge is shown, as pots' `judgeContextMessages`.
const RECENT: usize = 20;
/// How many declined messages a channel keeps for its next turn.
const UNREAD: usize = 50;

/// A bot: the three parts a run needs.
pub struct Agent {
    model: Arc<dyn Model>,
    host: Arc<dyn ToolHost>,
    store: Arc<dyn RunStore>,
    /// The run's shape — preamble, turn cap — the same for every conversation.
    spec: RunSpec,
    /// The system prompt, built for every turn so an edit to `AGENTS.md` or a skill is the next
    /// turn's. `None` keeps the spec's own preamble.
    prompt: Option<Prompt>,
    /// How much room the model has, when the profile says. `None` sends the conversation as
    /// it stands.
    budget: Option<ContextBudget>,
    /// Whether the model keeps a native JSON-schema constraint, when its
    /// profile says so (`structured_output = true`). Passed to the loop as
    /// a capability; a request that carries no schema is unaffected.
    structured_output: bool,
    /// What the host serves, asked once: a run advertises the catalogue it started with.
    tools: Vec<ToolDef>,
    /// Who decides an overheard batch. `None`: every message wakes the bot, which decides
    /// for itself whether to say anything (pots' `off`).
    judge: Option<Judge>,
    /// Where the judge's verdicts are kept, one per message. `None` keeps none.
    verdicts: Option<Memories>,
    /// What the store says bears on a turn, put into its prompt. `None` asks nothing.
    recall: Option<Recall>,
    /// Where a turn's trace is written. `None` runs untraced, exactly as
    /// before this existed; a bound is not a requirement.
    tracer: Option<crate::tracing::Tracer>,
    /// Each channel's last messages, its own answers among them, as the judge is shown them.
    recent: Mutex<HashMap<ContextId, VecDeque<Line>>>,
    /// Each channel's messages the judge declined, for its next turn.
    unread: Mutex<HashMap<ContextId, Vec<Arrival>>>,
}

impl Agent {
    /// Assemble a bot, asking the tool host what it serves.
    pub async fn new(
        model: Arc<dyn Model>,
        host: Arc<dyn ToolHost>,
        store: Arc<dyn RunStore>,
        spec: RunSpec,
    ) -> Result<Self, TurnError> {
        let tools = host.definitions().await?;
        Ok(Self {
            model,
            host,
            store,
            spec,
            prompt: None,
            budget: None,
            structured_output: false,
            tools,
            judge: None,
            verdicts: None,
            recall: None,
            tracer: None,
            recent: Mutex::new(HashMap::new()),
            unread: Mutex::new(HashMap::new()),
        })
    }

    /// The same bot, with `judge` deciding the batches nobody addressed to it.
    pub fn with_judge(mut self, judge: Judge) -> Self {
        self.judge = Some(judge);
        self
    }

    /// The same bot, keeping the judge's verdicts in `store`.
    pub fn with_verdicts(mut self, store: Memories) -> Self {
        self.verdicts = Some(store);
        self
    }

    /// The same bot, given what `recall` says bears on each turn.
    pub fn with_recall(mut self, recall: Recall) -> Self {
        self.recall = Some(recall);
        self
    }

    /// The same bot, tracing each turn into `tracer`'s store. Tracing is a
    /// debug view: a turn that cannot be traced runs exactly as before.
    pub fn with_tracer(mut self, tracer: crate::tracing::Tracer) -> Self {
        self.tracer = Some(tracer);
        self
    }

    /// The verdict already kept for every one of `messages`, as one: each answer the lowest
    /// of theirs, as pots takes a batch's. `None` when any has none, or the store cannot say.
    async fn kept(&self, context: &ContextId, messages: &[String]) -> Option<Verdict> {
        let store = self.verdicts.as_ref()?;
        let kept = match store.verdicts(context.as_str(), messages).await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::warn!(%context, %error, "the kept verdicts could not be read");
                return None;
            }
        };
        let kept: Vec<Kept> = kept.into_iter().collect::<Option<_>>()?;
        kept.iter()
            .map(|kept| Verdict {
                related: kept.related,
                respond: kept.respond,
            })
            .reduce(|a, b| Verdict {
                related: a.related.min(b.related),
                respond: a.respond.min(b.respond),
            })
    }

    /// Keep `verdict` for `messages`, so they are not judged again.
    async fn keep(&self, context: &ContextId, messages: &[String], verdict: Verdict, model: &str) {
        let Some(store) = &self.verdicts else {
            return;
        };
        let kept = Kept {
            related: verdict.related,
            respond: verdict.respond,
            model: model.to_string(),
        };
        if let Err(error) = store.keep_verdicts(context.as_str(), messages, &kept).await {
            tracing::warn!(%context, %error, "the verdict was not kept; a redelivery asks again");
        }
    }

    /// What the bot is called, for the judge.
    fn name(&self) -> String {
        self.prompt
            .as_ref()
            .and_then(Prompt::name)
            .unwrap_or("the bot")
            .to_string()
    }

    /// The gate: whether `arrivals` wake the bot. Addressed, they do; overheard, the judge
    /// says, shown the channel's last messages with these marked new.
    async fn wakes(&self, context: &ContextId, arrivals: &[Arrival]) -> bool {
        let Some(judge) = &self.judge else {
            return true;
        };
        if arrivals.iter().any(|arrival| arrival.addressed) {
            return true;
        }
        let messages: Vec<String> = arrivals
            .iter()
            .filter_map(|arrival| arrival.message_id.clone())
            .collect();
        if messages.len() == arrivals.len()
            && let Some(verdict) = self.kept(context, &messages).await
        {
            let woke = verdict.wakes(judge.threshold());
            tracing::info!(
                %context,
                events = arrivals.len(),
                related = verdict.related,
                respond = verdict.respond,
                threshold = judge.threshold(),
                decision = if woke { "woke" } else { "declined" },
                "judge (kept verdict)"
            );
            return woke;
        }
        let now = Utc::now();
        let mut conversation: Vec<Line> = lock(&self.recent)
            .get(context)
            .map(|lines| lines.iter().cloned().collect())
            .unwrap_or_default();
        conversation.extend(arrivals.iter().map(|arrival| Line {
            id: arrival.message_id.clone(),
            author: arrival.person.clone(),
            text: arrival.text.clone(),
            at: now,
            new: true,
        }));
        let responsibilities = self
            .prompt
            .as_ref()
            .map(Prompt::responsibilities)
            .unwrap_or_default();
        match judge
            .judge(
                &self.name(),
                &responsibilities,
                context.as_str(),
                &conversation,
            )
            .await
        {
            Ok(verdict) => {
                self.keep(context, &messages, verdict, judge.name()).await;
                let woke = verdict.wakes(judge.threshold());
                tracing::info!(
                    %context,
                    events = arrivals.len(),
                    related = verdict.related,
                    respond = verdict.respond,
                    threshold = judge.threshold(),
                    model = judge.name(),
                    decision = if woke { "woke" } else { "declined" },
                    "judge"
                );
                woke
            }
            Err(error) => {
                tracing::warn!(%context, %error, model = judge.name(), "the judge failed: the bot decides");
                true
            }
        }
    }

    /// Keep `lines` as `context`'s latest messages, for the judge.
    fn remember(&self, context: &ContextId, lines: impl IntoIterator<Item = Line>) {
        let mut recent = lock(&self.recent);
        let kept = recent.entry(context.clone()).or_default();
        for line in lines {
            kept.push_back(Line { new: false, ..line });
            while kept.len() > RECENT {
                kept.pop_front();
            }
        }
    }

    fn heard(&self, context: &ContextId, arrivals: &[Arrival]) {
        let now = Utc::now();
        self.remember(
            context,
            arrivals.iter().map(|arrival| Line {
                id: arrival.message_id.clone(),
                author: arrival.person.clone(),
                text: arrival.text.clone(),
                at: now,
                new: false,
            }),
        );
    }

    /// The same bot, its system prompt built by `prompt` for every turn.
    pub fn with_prompt(mut self, prompt: Prompt) -> Self {
        self.prompt = Some(prompt);
        self
    }

    /// The same bot on a model with `budget` of room, so its conversations are compacted to
    /// fit rather than sent whole.
    pub fn with_budget(mut self, budget: ContextBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// The same bot on a model whose endpoint keeps a native JSON-schema
    /// constraint, when its profile says so.
    pub fn with_structured_output(mut self, structured_output: bool) -> Self {
        self.structured_output = structured_output;
        self
    }

    /// What the batch says, as one message: a line per arrival, headed by its address and
    /// its sender when it has them.
    ///
    /// The address is what `send` and `react` take, so the agent can answer or react to a
    /// message; the speaker is how it tells two people in a group apart.
    fn prompt(arrivals: &[Arrival]) -> String {
        arrivals
            .iter()
            .map(|arrival| {
                let head = [arrival.message_id.as_deref(), arrival.person.as_deref()]
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
                    .join(" ");
                if head.is_empty() {
                    arrival.text.clone()
                } else {
                    format!("[{head}] {}", arrival.text)
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Turns for Agent {
    async fn turn(
        &self,
        context: &ContextId,
        arrivals: &[Arrival],
        watchers: &Watchers,
        steer: &Steer,
    ) -> Result<String, TurnError> {
        let woke = self.wakes(context, arrivals).await;
        self.heard(context, arrivals);
        if !woke {
            // A declined batch is still an episode worth seeing: a `wake`
            // trace naming only where it happened, with no words from it.
            if let Some(tracer) = &self.tracer {
                let mut attrs = surrealdb::types::Object::new();
                attrs.insert("wake.declined", true);
                attrs.insert("wake.events", arrivals.len() as i64);
                let episode =
                    crate::tracing::TurnTrace::open(
                        tracer.clone(),
                        "wake",
                        context.as_str(),
                        attrs,
                    )
                    .await;
                episode.finish(None);
            }
            {
                let mut unread = lock(&self.unread);
                let held = unread.entry(context.clone()).or_default();
                held.extend(arrivals.iter().cloned());
                let over = held.len().saturating_sub(UNREAD);
                held.drain(..over);
            }
            // Mirror the hold into rows: a restart must find these again.
            // A write that fails is logged and the in-memory hold stands —
            // the arrival is never lost for the DB's sake, and the next
            // decline retries the mirror.
            if let Some(store) = &self.verdicts {
                let rows: Vec<Held> = arrivals
                    .iter()
                    .map(|arrival| {
                        Held::new(
                            arrival.message_id.clone(),
                            arrival.person.clone(),
                            arrival.text.clone(),
                            arrival.addressed,
                        )
                    })
                    .collect();
                if let Err(error) = store
                    .hold_arrivals(context.as_str(), &rows, UNREAD)
                    .await
                {
                    tracing::warn!(%context, %error, "declined arrivals were held in memory only; the durable hold failed");
                }
            }
            return Ok(String::new());
        }
        // What the judge let pass before, then this: the unread delta, oldest first.
        let mut held = lock(&self.unread).remove(context).unwrap_or_default();
        // Rows a previous process held and this one never saw: read them
        // back ahead of the cache, deduped by platform id. Their keys are
        // released only once this turn's save has succeeded (below).
        let mut held_keys: Vec<serde_json::Value> = Vec::new();
        // A durable read that fails — a malformed row names itself in the
        // store's error — leaves the rows standing; this turn proceeds on
        // the in-memory hold alone, and the failure is in the log by name
        // rather than silently cache-only forever.
        let stored_rows = match &self.verdicts {
            Some(store) => match store.held_arrivals(context.as_str()).await {
                Ok(rows) => Some(rows),
                Err(error) => {
                    tracing::warn!(%context, %error, "held arrivals could not be read; this turn reads the in-memory hold only");
                    None
                }
            },
            None => None,
        };
        if let Some(rows) = stored_rows {
            let known: std::collections::HashSet<&str> = held
                .iter()
                .filter_map(|arrival| arrival.message_id.as_deref())
                .collect();
            // No-id arrivals have no durable key to dedupe by; this
            // process's own holds are recognised by speaker and words, so
            // nothing is read twice in one batch.
            let known_words: std::collections::HashSet<(&str, &str)> = held
                .iter()
                .filter(|arrival| arrival.message_id.is_none())
                .map(|arrival| {
                    (
                        arrival.person.as_deref().unwrap_or(""),
                        arrival.text.as_str(),
                    )
                })
                .collect();
            let mut from_rows: Vec<Arrival> = Vec::new();
            for row in rows {
                if let Some(key) = &row.key {
                    held_keys.push(key.clone());
                }
                if row
                    .message_id
                    .as_deref()
                    .is_some_and(|id| known.contains(id))
                {
                    continue;
                }
                if row.message_id.is_none()
                    && known_words.contains(&(
                        row.person.as_deref().unwrap_or(""),
                        row.text.as_str(),
                    ))
                {
                    continue;
                }
                from_rows.push(Arrival {
                    message_id: row.message_id,
                    person: row.person,
                    text: row.text,
                    addressed: row.addressed,
                });
            }
            from_rows.extend(held);
            held = from_rows;
        }
        let batch: Vec<Arrival> = held
            .iter()
            .cloned()
            .chain(arrivals.iter().cloned())
            .collect();

        let mut spec = self.spec.clone();
        if let Some(prompt) = &self.prompt {
            // A run already in flight keeps the prompt it was checkpointed with; this is the
            // one a new run starts from.
            spec.preamble = Some(prompt.conversation(context.as_str())?);
        }
        // What the store says bears on this batch goes into the prompt as a document, which
        // rig places after the system preamble; a resumed run keeps the prompt it was
        // checkpointed with, so this is the new run's.
        if let Some(recall) = &self.recall
            && let Some(section) = recall.section(&batch).await
        {
            spec.static_context.push(Document {
                id: "memory".to_string(),
                text: section,
                additional_props: HashMap::new(),
            });
        }
        let config = RunConfig::new(spec)
            .with_tools(&self.tools)?
            .with_capabilities(
                rig_core::completion::ProviderCapabilities::new()
                    .with_native_output_tool_composition(self.structured_output),
            );
        let config = match self.budget {
            Some(budget) => config.with_budget(budget),
            None => config,
        };
        let emit = |fragment: Fragment| watchers.emit(fragment);
        // The trace opens here, after the gate: a resumed run keeps the
        // prompt it was checkpointed with, and its episode is this drive.
        // The wrappers exist only for this turn; dropping them after the
        // drive costs nothing the next turn does not rebuild.
        let episode = match &self.tracer {
            Some(tracer) => {
                let mut attrs = surrealdb::types::Object::new();
                attrs.insert("turn.events", batch.len() as i64);
                Some(
                    crate::tracing::TurnTrace::open(
                        tracer.clone(),
                        "turn",
                        context.as_str(),
                        attrs,
                    )
                    .await,
                )
            }
            None => None,
        };
        let (model, host): (Arc<dyn Model>, Arc<dyn ToolHost>) = match &episode {
            Some(episode) => match episode.handles() {
                Some(handles) => {
                    let tracer = self.tracer.clone().expect("episode implies a tracer");
                    (
                        Arc::new(crate::tracing::TracedModel::new(
                            Arc::clone(&self.model),
                            tracer.clone(),
                            Some(handles.clone()),
                        )),
                        Arc::new(crate::tracing::TracedTools::new(
                            Arc::clone(&self.host),
                            tracer,
                            Some(handles),
                        )),
                    )
                }
                None => (Arc::clone(&self.model), Arc::clone(&self.host)),
            },
            None => (Arc::clone(&self.model), Arc::clone(&self.host)),
        };
        let mut driver = Driver::new(&*model, &*host, &*self.store);
        // Watched, the model is asked to stream; nobody watching, the turn is what it was.
        if watchers.any() {
            driver = driver.with_events(&emit);
        }
        // What arrives while the bot works joins this turn, unjudged, as in pots: the bot is
        // already in the conversation.
        let steer_hook = || {
            let arrived = steer.take();
            if arrived.is_empty() {
                return None;
            }
            self.heard(context, &arrived);
            Some(Self::prompt(&arrived))
        };
        driver = driver.with_steer(&steer_hook);
        let outcome = match driver
            .drive(
                context.as_str(),
                &config,
                Self::prompt(&batch),
                Stop::AtDone,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                if let Some(episode) = episode {
                    episode.finish(Some(&error.to_string()));
                }
                // A turn that failed read nothing: what was held stays unread for the retry.
                if !held.is_empty() {
                    let mut unread = lock(&self.unread);
                    let kept = unread.entry(context.clone()).or_default();
                    kept.splice(0..0, held);
                }
                return Err(error.into());
            }
        };

        if let Some(episode) = episode {
            episode.finish(None);
        }
        // No response means the turn did not reach `Done` — a suspension, which only a test
        // asks for today. The answer is then empty: the checkpoint is what says where it is.
        // A suspended turn read its held arrivals but did not finish, so
        // they stay held — rows standing, cache re-held here — exactly as
        // a failed turn leaves them. Releasing rows for a turn that never
        // completed would lose them for good.
        if outcome.response.is_none() {
            if !held.is_empty() {
                let mut unread = lock(&self.unread);
                let kept = unread.entry(context.clone()).or_default();
                kept.splice(0..0, held.iter().cloned());
            }
            return Ok(String::new());
        }
        // The turn saved: the held rows it read have been consumed.
        // Released here and not before, so a failed or suspended turn
        // leaves them standing for the retry above. A release that fails
        // is logged; the rows would reappear next turn, seen and said
        // twice rather than lost.
        if let Some(store) = &self.verdicts
            && !held_keys.is_empty()
            && let Err(error) = store.release_arrivals(&held_keys).await
        {
            tracing::warn!(%context, %error, "held arrivals were read but not released; the next turn reads them again");
        }
        let answer = outcome
            .response
            .as_ref()
            .map(|response| response.output())
            .unwrap_or_default();
        if !answer.trim().is_empty() {
            self.remember(
                context,
                [Line {
                    id: None,
                    author: Some(self.name()),
                    text: answer.clone(),
                    at: Utc::now(),
                    new: false,
                }],
            );
        }
        Ok(answer)
    }
}

/// `mutex`, poisoned or not: what it guards is a cache, not an invariant.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
