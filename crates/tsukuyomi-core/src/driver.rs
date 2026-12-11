//! The loop: step, call, answer, checkpoint, resume.
//!
//! Everything that decides *what* happens is rig's; everything that decides *when it is
//! safe to write down* is [`crate::run`]. What is left for the driver is the order:
//!
//! 1. load the checkpoint for the conversation, or start a run and checkpoint it before
//!    its first model call (a crash then costs a prompt, not the prompt and a call);
//! 2. on [`Step::Model`], ask the [`Model`] — to stream, when the drive has a watcher
//!    ([`Driver::with_events`]), which changes what leaves early and nothing that is
//!    saved; on [`Step::Tools`], run every call through the [`ToolHost`], then
//!    [`settle`](crate::run::ToolBatch::settle) and **save**;
//! 3. on [`Step::Done`], clear the checkpoint, append the turn to the conversation, and
//!    hand back rig's final response.
//!
//! A run that stops anywhere else resumes from the last saved boundary. rig re-issues the
//! model call (safe: it costs tokens), never the tool (not safe: it is a side effect).
//!
//! # What the model reads, and what is kept
//!
//! The conversation in the store is the transcript, whole. What a new run is seeded with is a
//! projection of it ([`crate::compact::soft`]), because a conversation outgrows a context
//! window while a transcript does not. Only the seed is projected: a run already in flight
//! carries the history it started with, so a resumed run is not compacted, and the next turn
//! picks it up instead.

use rig_agent::run::{ModelTurnOutcome, response::PromptResponse};
use rig_core::completion::Message;

use crate::compact::{self, Trimmed};
use crate::error::{Error, Result};
use crate::host::ToolHost;
use crate::model::{Delta, Model};
use crate::run::{Run, RunConfig, Step};
use crate::store::{RunStore, TurnState};

/// When to stop driving.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Stop {
    /// Run to `Done`.
    #[default]
    AtDone,
    /// Stop immediately after the first tool batch is executed and its checkpoint saved,
    /// leaving the run in flight. This is what a test uses to end a process at the exact
    /// place a restart has to be survivable.
    AfterFirstToolBatch,
}

/// How a drive ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The run finished.
    Done,
    /// The run was left in flight, checkpointed, by [`Stop::AfterFirstToolBatch`].
    Suspended,
}

/// What one drive did.
#[derive(Debug)]
pub struct Outcome {
    /// Whether the run it drove was loaded from the store rather than started here.
    pub resumed: bool,
    /// Whether it finished.
    pub status: Status,
    /// Model calls made by this process.
    pub model_calls: usize,
    /// Tool batches executed by this process.
    pub tool_batches: usize,
    /// rig's final response, when the run finished.
    pub response: Option<PromptResponse>,
    /// What this drive's projection cost the conversation, when it trimmed anything.
    ///
    /// `None` when nothing was trimmed — including a resumed run, which keeps the history it
    /// started with and so cannot be compacted here.
    pub compaction: Option<Trimmed>,
}

/// One fragment of a turn: which model call of this drive produced it, and what it was.
///
/// `call` counts from 1 in the drive that emitted it, so a consumer can tell the text a model
/// wrote before a tool batch from the text of the call after it. A resumed drive counts
/// again from 1: the fragments of a call made before a restart went to whoever was watching
/// then.
#[derive(Debug, Clone, PartialEq)]
pub struct Fragment {
    /// The model call, counted in this drive.
    pub call: usize,
    /// What it produced.
    pub delta: Delta,
}

/// Where a drive's fragments go.
pub type Events<'a> = &'a (dyn Fn(Fragment) + Send + Sync);

/// The loop, with the three things it reaches out to.
pub struct Driver<'a> {
    /// Answers prepared requests.
    pub model: &'a dyn Model,
    /// Holds the tools.
    pub host: &'a dyn ToolHost,
    /// Keeps the run and the conversation.
    pub store: &'a dyn RunStore,
    /// Who watches the turn's fragments. `None` asks for complete replies, as a drive always
    /// did; with a watcher the model is asked to stream, and the reply it settles is the same.
    pub events: Option<Events<'a>>,
}

impl<'a> Driver<'a> {
    /// A driver over its three parts.
    pub fn new(model: &'a dyn Model, host: &'a dyn ToolHost, store: &'a dyn RunStore) -> Self {
        Self {
            model,
            host,
            store,
            events: None,
        }
    }

    /// The same driver, streaming each model call's fragments to `events`.
    ///
    /// Streaming is an extra channel, not a different loop: the checkpoints, the saves and
    /// the final response are those of [`Driver::drive`] without it.
    pub fn with_events(mut self, events: Events<'a>) -> Self {
        self.events = Some(events);
        self
    }

    /// Drive `conversation` to `stop`, resuming the run the store holds for it.
    ///
    /// `prompt` is used only when the store has no run in flight: a resumed run carries
    /// its own prompt, and the conversation's earlier turns come from the store.
    pub async fn drive(
        &self,
        conversation: &str,
        config: &RunConfig,
        prompt: impl Into<Message>,
        stop: Stop,
    ) -> Result<Outcome> {
        let stored = self.store.load(conversation).await?;
        // The transcript, whole: what the store keeps and what this turn is appended to.
        let history = stored.messages;
        let (resumed, mut run, compaction) = match stored.run {
            Some(checkpoint) => (true, checkpoint.into_unsettled(), None),
            None => {
                // What the model reads: the same conversation, shaped to fit the window. The
                // history kept beside it is the transcript, untrimmed.
                let mut projected = history.clone();
                let compaction = config
                    .budget
                    .map(|budget| compact::soft(&mut projected, &budget));
                let settled = Run::start(prompt).with_history(projected);
                let checkpoint = settled.checkpoint();
                // The boundary before the first model call: a run exists, nothing has been
                // asked, and nothing has been done.
                self.store
                    .save(conversation, TurnState::in_flight(&checkpoint, &history))
                    .await?;
                (
                    false,
                    checkpoint.into_unsettled(),
                    compaction.filter(Trimmed::any),
                )
            }
        };

        let mut model_calls = 0;
        let mut tool_batches = 0;
        loop {
            match run.step(config)? {
                Step::Model { turn: _, request } => {
                    model_calls += 1;
                    let reply = match self.events {
                        None => self.model.complete(*request).await?,
                        Some(events) => {
                            let call = model_calls;
                            let sink = move |delta| events(Fragment { call, delta });
                            self.model.stream(*request, &sink).await?
                        }
                    };
                    match run.accept(reply)? {
                        ModelTurnOutcome::Continue { .. } => {}
                        other => {
                            return Err(Error::Unsupported {
                                what: match other {
                                    ModelTurnOutcome::NeedsResolution(_) => {
                                        "invalid tool-call resolution"
                                    }
                                    _ => "a retried or repaired turn",
                                },
                            });
                        }
                    }
                }
                Step::Tools(mut batch) => {
                    tool_batches += 1;
                    for call in batch.open() {
                        if call.malformed {
                            batch.skip_malformed(call.index)?;
                            continue;
                        }
                        match self.host.execute(&call.name, &call.arguments).await {
                            Ok(result) => batch.answer(call.index, result)?,
                            // A tool that fails is a fact the model should see, not a dead
                            // run: the failure becomes the call's result.
                            Err(error) => batch.fail(call.index, error.to_string())?,
                        }
                    }
                    let checkpoint = batch.settle(run)?;
                    // The boundary the store exists for: the tools have run, so the run may
                    // be written down; the conversation is unchanged, and is written with it
                    // so that the pair is never half of one save.
                    self.store
                        .save(conversation, TurnState::in_flight(&checkpoint, &history))
                        .await?;
                    if stop == Stop::AfterFirstToolBatch && tool_batches == 1 {
                        return Ok(Outcome {
                            resumed,
                            status: Status::Suspended,
                            model_calls,
                            tool_batches,
                            response: None,
                            compaction,
                        });
                    }
                    run = checkpoint.into_unsettled();
                }
                Step::Done(response) => {
                    // The end of a turn, in one save: the run in flight is cleared and the
                    // turn is appended, because either alone is a bug — a cleared run with
                    // no messages loses the turn, and messages without a cleared run
                    // replay it.
                    let mut messages = history.clone();
                    messages.extend(response.messages.iter().cloned());
                    self.store
                        .save(conversation, TurnState::finished(&messages))
                        .await?;
                    return Ok(Outcome {
                        resumed,
                        status: Status::Done,
                        model_calls,
                        tool_batches,
                        response: Some(*response),
                        compaction,
                    });
                }
            }
        }
    }
}
