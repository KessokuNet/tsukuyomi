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
//! Concurrency is inherited, not managed here: one `Agent` is shared by every context's task
//! and holds no per-conversation state. All the state a turn needs is keyed by the context
//! id in the store, which is why two chats can run at once through one `Agent`.

use std::sync::Arc;

use rig_agent::run::RunSpec;
use tsukuyomi_core::{
    ContextBudget, Driver, Fragment, Model, RunConfig, RunStore, Stop, ToolDef, ToolHost,
};

use crate::channels::{Arrival, ContextId, TurnError, Turns, Watchers};
use crate::prompt::Prompt;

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
    /// What the host serves, asked once: a run advertises the catalogue it started with.
    tools: Vec<ToolDef>,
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
            tools,
        })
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
    ) -> Result<String, TurnError> {
        let mut spec = self.spec.clone();
        if let Some(prompt) = &self.prompt {
            // A run already in flight keeps the prompt it was checkpointed with; this is the
            // one a new run starts from.
            let platform = context
                .as_str()
                .split_once(':')
                .map(|(namespace, _)| namespace);
            spec.preamble = Some(prompt.system(platform)?);
        }
        let config = RunConfig::new(spec).with_tools(&self.tools)?;
        let config = match self.budget {
            Some(budget) => config.with_budget(budget),
            None => config,
        };
        let emit = |fragment: Fragment| watchers.emit(fragment);
        let mut driver = Driver::new(&*self.model, &*self.host, &*self.store);
        // Watched, the model is asked to stream; nobody watching, the turn is what it was.
        if watchers.any() {
            driver = driver.with_events(&emit);
        }
        let outcome = driver
            .drive(
                context.as_str(),
                &config,
                Self::prompt(arrivals),
                Stop::AtDone,
            )
            .await?;

        // No response means the turn did not reach `Done` — a suspension, which only a test
        // asks for today. The answer is then empty: the checkpoint is what says where it is.
        Ok(outcome
            .response
            .as_ref()
            .map(|response| response.output())
            .unwrap_or_default())
    }
}
