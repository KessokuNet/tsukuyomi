//! One turn, for one context: a batch of arrivals in, an answer out.
//!
//! The middle between the shard and the loop. [`crate::channels`] decides *when* a context
//! runs and hands over everything that waited; [`tsukuyomi_core::Driver`] decides *what* a
//! run does, stepping rig's `AgentRun` and checkpointing it where it may be written down.
//! Neither of them knows the other exists, and this module is the join:
//!
//! 1. the batch becomes one message — the unread delta, with who said what — not one turn
//!    per arrival;
//! 2. the driver runs to `Done`, resuming whatever checkpoint the conversation has;
//! 3. what the model finally said goes to the [`Speaker`], which is the messenger's half:
//!    the turn is over when the words have somewhere to go.
//!
//! Concurrency is inherited, not managed here: one `Agent` is shared by every context's task
//! and holds no per-conversation state. All the state a turn needs is keyed by the context
//! id in the store, which is why two chats can run at once through one `Agent`.

use std::sync::Arc;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use tsukuyomi_core::{Driver, Model, RunConfig, RunStore, Stop, ToolDef, ToolHost};

use crate::channels::{Arrival, ContextId, TurnError, Turns};

/// Where a turn's answer goes.
///
/// One method, because an answer is one message today: a platform that edits, threads or
/// buttons a reply is a later concern, and it belongs to the messenger that owns that
/// surface rather than to the loop.
#[async_trait]
pub trait Speaker: Send + Sync {
    /// Say `text` in `context`.
    async fn say(&self, context: &ContextId, text: &str) -> Result<(), TurnError>;
}

/// An answer printed as it is made: the terminal messenger, and what a test watches.
pub struct Stdout;

#[async_trait]
impl Speaker for Stdout {
    async fn say(&self, context: &ContextId, text: &str) -> Result<(), TurnError> {
        println!("{context}> {text}");
        Ok(())
    }
}

/// A bot: the three parts a run needs, plus where its answers go.
pub struct Agent {
    model: Arc<dyn Model>,
    host: Arc<dyn ToolHost>,
    store: Arc<dyn RunStore>,
    speaker: Arc<dyn Speaker>,
    /// The run's shape — preamble, budget — the same for every conversation.
    spec: RunSpec,
    /// What the host serves, asked once: a run advertises the catalogue it started with.
    tools: Vec<ToolDef>,
}

impl Agent {
    /// Assemble a bot, asking the tool host what it serves.
    pub async fn new(
        model: Arc<dyn Model>,
        host: Arc<dyn ToolHost>,
        store: Arc<dyn RunStore>,
        speaker: Arc<dyn Speaker>,
        spec: RunSpec,
    ) -> Result<Self, TurnError> {
        let tools = host.definitions().await?;
        Ok(Self {
            model,
            host,
            store,
            speaker,
            spec,
            tools,
        })
    }

    /// What the batch says, as one message: a line per arrival, named when it has a name.
    ///
    /// The speaker is part of the text because the model has no other way to tell two people
    /// in a group apart yet; structured parts arrive with the platform adapters.
    fn prompt(arrivals: &[Arrival]) -> String {
        arrivals
            .iter()
            .map(|arrival| match &arrival.person {
                Some(person) => format!("{person}: {}", arrival.text),
                None => arrival.text.clone(),
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[async_trait]
impl Turns for Agent {
    async fn turn(&self, context: &ContextId, arrivals: &[Arrival]) -> Result<(), TurnError> {
        let config = RunConfig::new(self.spec.clone()).with_tools(&self.tools)?;
        let outcome = Driver::new(&*self.model, &*self.host, &*self.store)
            .drive(
                context.as_str(),
                &config,
                Self::prompt(arrivals),
                Stop::AtDone,
            )
            .await?;

        // No response means the turn did not reach `Done` — a suspension, which only a test
        // asks for today. Nothing is spoken then: the checkpoint is what says where it is.
        if let Some(response) = outcome.response.as_ref() {
            let answer = response.output();
            if !answer.trim().is_empty() {
                self.speaker.say(context, &answer).await?;
            }
        }
        Ok(())
    }
}
