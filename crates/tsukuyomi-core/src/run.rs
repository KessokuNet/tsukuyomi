//! The run, and the boundary rule, as types.
//!
//! rig's [`AgentRun`] is a step machine with a `Serialize` on it, which is exactly the
//! wrong affordance: it will happily serialize a run that is halfway through a tool batch.
//! Loaded back, such a run re-emits `CallTools` (rig is idempotent on purpose), and the
//! tools run a second time. On this side that is not a decision anyone should have to
//! remember, so the serialization is taken away and given back only at the boundary:
//!
//! ```text
//! Run::start(prompt)            Run<Settled>     ── checkpoint() ──▶ Checkpoint ──▶ store
//!        │                                              ▲
//!        │ into_unsettled()                             │ settle()
//!        ▼                                              │
//! Run<Unsettled> ── step() ──▶ Step::Tools(batch) ──────┘  (refuses while a call is open)
//! ```
//!
//! * [`Run<Settled>`] is a run at a boundary: nothing of a tool batch is outstanding.
//! * [`Run<Unsettled>`] is a run in flight. It has **no** `Serialize` — not a hidden one,
//!   not a `#[doc(hidden)]` one (a serialized run in flight would be a run where a tool
//!   may run twice after a restart):
//!
//! ```compile_fail,E0277
//! use tsukuyomi_core::Run;
//! let run = Run::start("hello").into_unsettled();
//! let _ = serde_json::to_string(&run);
//! ```
//!
//! * [`Checkpoint`] is the persisted form, and [`ToolBatch::settle`] is the only way to
//!   make one once tools have run. `settle` takes the [`Run<Unsettled>`] by value, so a
//!   batch cannot be settled into the wrong run.
//!
//! A fresh run is at a boundary by construction, so a first model call may be checkpointed
//! before it is made: a crash then costs the prompt, not the prompt and the price of a
//! second first call.

use std::marker::PhantomData;
use std::sync::Arc;

use rig_agent::run::ToolAnswer;
use rig_agent::run::{
    AgentRun, AgentRunStep, ModelTurn, ModelTurnOutcome, PendingToolCall, TurnPolicy,
    prepare::prepare_request,
};
use rig_core::completion::{
    CompletionRequest, Message, ProviderCapabilities, ToolDefinition, Usage,
};
use rig_core::tool::{ToolExecutionError, ToolOutput, ToolResult};

use crate::compact::ContextBudget;
use crate::error::{Error, Result};
use crate::model::ModelReply;
use crate::tool::{OpenCall, ToolDef};

/// How many model calls a run gets unless it says otherwise.
///
/// rig's own default is one, which is right for a single prompt and wrong for an agent:
/// a run is a turn, and a turn is a few tool round trips.
pub const DEFAULT_MAX_TURNS: usize = 16;

/// Marker: the run is at a persistable boundary.
#[derive(Debug, Clone, Copy)]
pub struct Settled;

/// Marker: the run is in flight, and may have a tool batch open.
#[derive(Debug, Clone, Copy)]
pub struct Unsettled;

/// What a run is configured with: the prompt settings, the model's capabilities, and the
/// tools it may call.
///
/// Passed to every [`Run::step`] rather than stored in the run, so a run restored from a
/// checkpoint is driven with the configuration of the process that resumes it — which is
/// the point of resuming in another process.
#[derive(Debug, Clone, Default)]
pub struct RunConfig {
    /// Preamble, token cap, tool choice: what rig's `prepare_request` builds the request
    /// from.
    pub spec: rig_agent::run::RunSpec,
    /// What the model accepts (native structured output beside tools, forced tool
    /// choice). Conservative by default.
    pub capabilities: ProviderCapabilities,
    /// The tools to advertise, in the order the model sees them.
    pub tools: Vec<Arc<ToolDefinition>>,
    /// How much room the model has, when the caller knows.
    ///
    /// `None` sends the conversation as it stands, which is what a test wants and what a
    /// profile that names no window gets.
    pub budget: Option<ContextBudget>,
}

impl RunConfig {
    /// A configuration with `spec` and no tools.
    pub fn new(spec: rig_agent::run::RunSpec) -> Self {
        Self {
            spec,
            ..Self::default()
        }
    }

    /// The same configuration advertising `tools`.
    pub fn with_tools(mut self, tools: &[ToolDef]) -> Result<Self> {
        self.tools = tools.iter().map(ToolDef::to_rig).collect::<Result<_>>()?;
        Ok(self)
    }

    /// The same configuration, on a model with `budget` of room.
    pub fn with_budget(mut self, budget: ContextBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// The same configuration declaring what its model accepts: whether a
    /// native structured-output schema composes with tool calls, and
    /// whether the model rejects a forced tool choice (so rig does not
    /// force its output tool). Conservative defaults stand unless a
    /// profile says otherwise.
    pub fn with_capabilities(mut self, capabilities: ProviderCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }
}

/// A rig run we drive, tagged with where it stands relative to the boundary.
pub struct Run<S> {
    inner: AgentRun,
    /// The policy of the model call in flight. Kept between [`Run::step`] and
    /// [`Run::accept`] because rig's turn carries it and only the driver has it.
    policy: Option<TurnPolicy>,
    boundary: PhantomData<S>,
}

impl<S> Run<S> {
    fn from_inner(inner: AgentRun) -> Self {
        Self {
            inner,
            policy: None,
            boundary: PhantomData,
        }
    }

    /// How many model calls the run has made.
    pub fn turn(&self) -> usize {
        self.inner.turn()
    }

    /// The tokens the run has spent so far.
    pub fn usage(&self) -> Usage {
        self.inner.usage()
    }

    /// The conversation as rig repairs it: every call paired with its answer, unmatched
    /// calls closed. This is what a caller carrying the conversation forwards.
    pub fn history(&self) -> Vec<Message> {
        self.inner.canonical_history()
    }

    /// Whether the run has finished.
    pub fn is_done(&self) -> bool {
        self.inner.is_done()
    }
}

impl Run<Settled> {
    /// A run for `prompt`, at a boundary before anything has been asked.
    pub fn start(prompt: impl Into<Message>) -> Self {
        Self::from_inner(AgentRun::new(prompt).max_turns(DEFAULT_MAX_TURNS))
    }

    /// The most model calls this run may make.
    pub fn max_turns(mut self, max_turns: usize) -> Self {
        self.inner = self.inner.max_turns(max_turns);
        self
    }

    /// Seed the run with the conversation so far, which the loop owns (see
    /// [`crate::store`]).
    pub fn with_history(mut self, history: impl IntoIterator<Item = Message>) -> Self {
        self.inner = self.inner.with_history(history);
        self
    }

    /// The persistable form of this run. Legal here and only here: a settled run has no
    /// unanswered tool call to re-emit.
    pub fn checkpoint(self) -> Checkpoint {
        Checkpoint { inner: self.inner }
    }

    /// Drive the run. From a boundary every step is allowed.
    pub fn into_unsettled(self) -> Run<Unsettled> {
        Run::from_inner(self.inner)
    }
}

impl Run<Unsettled> {
    /// Ask the run what it wants next.
    ///
    /// For a model call this prepares the request (rig's pure `prepare_request`) and
    /// records the tools advertised, so a resumed run can pair calls with definitions;
    /// for a tool step it hands out the [`ToolBatch`], which is the only way back to a
    /// boundary.
    pub fn step(&mut self, config: &RunConfig) -> Result<Step> {
        match self.inner.next_step()? {
            AgentRunStep::CallModel {
                prompt,
                history,
                turn,
            } => {
                let prepared = prepare_request(
                    &config.spec,
                    &config.capabilities,
                    (*prompt).clone(),
                    &history,
                    config.tools.clone(),
                    None,
                    None,
                )?;
                // Record what we offered: a resumed run checks its calls against this.
                self.inner.advertise_tools(turn, config.tools.clone());
                self.policy = Some(prepared.policy);
                Ok(Step::Model {
                    turn,
                    request: Box::new(prepared.request),
                })
            }
            AgentRunStep::CallTools { calls } => Ok(Step::Tools(ToolBatch::new(calls))),
            AgentRunStep::Done(response) => Ok(Step::Done(Box::new(response))),
        }
    }

    /// Apply one tool answer to the run in flight, leaving the batch open.
    ///
    /// Rig's `answer` marks that slot `Answered` and stays in
    /// `ExecutingTools`, so a checkpoint taken now resumes with only the calls
    /// still open. This is the per-call boundary the driver saves after each
    /// tool executes: a step already applied is never re-issued.
    pub fn apply_answer(&mut self, answer: ToolAnswer) -> Result<()> {
        Ok(self.inner.answer(answer)?)
    }

    /// The run as it stands, persistable mid-batch.
    ///
    /// Unlike [`Run::checkpoint`](Run<Settled>::checkpoint), which is only
    /// available settled, this clones the inner run in whatever state it is in:
    /// after [`apply_answer`](Self::apply_answer) the answered slots stay
    /// answered across a restart, and `next_step` re-issues only the open ones.
    pub fn checkpoint(&self) -> Checkpoint {
        Checkpoint { inner: self.inner.clone() }
    }

    /// Feed back the turn the model answered the last [`Step::Model`] with.
    pub fn accept(&mut self, reply: ModelReply) -> Result<ModelTurnOutcome> {
        let policy = self.policy.take().ok_or(Error::NoModelCall)?;
        let turn = ModelTurn::new(reply.head, reply.content, reply.usage, policy, reply.raw);
        Ok(self.inner.model_response(turn)?)
    }

    /// The cancellation error, carrying the repaired history (`None` when no run is in
    /// flight to cancel).
    pub fn cancel(&mut self, reason: impl Into<String>) -> Error {
        self.inner.cancel_error(reason).into()
    }
}

/// One step of a run.
pub enum Step {
    /// The run wants a model call. Answer it with [`Run::accept`].
    Model {
        /// Which model call of the run this is.
        turn: usize,
        /// The request to send, prepared by rig: history, preamble, tools and policy in
        /// one place. Boxed because it is much larger than the other variants.
        request: Box<CompletionRequest>,
    },
    /// The run wants these tool calls executed, and answered in full before anything is
    /// persisted.
    Tools(ToolBatch),
    /// The run is finished.
    Done(Box<rig_agent::run::response::PromptResponse>),
}

impl std::fmt::Debug for Step {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Model { turn, request } => formatter
                .debug_struct("Step::Model")
                .field("turn", turn)
                .field("messages", &request.chat_history.len())
                .field("tools", &request.tools.len())
                .finish(),
            Self::Tools(batch) => formatter
                .debug_struct("Step::Tools")
                .field("calls", &batch.calls.len())
                .finish(),
            Self::Done(response) => formatter
                .debug_struct("Step::Done")
                .field("output", &response.output())
                .finish(),
        }
    }
}

/// The tool calls of one `CallTools` step, and their answers.
///
/// Not `Clone`, not `Serialize`, and no way back to a [`Checkpoint`] but [`settle`]
/// (Self::settle). An open call is a side effect that has not happened yet; a run that
/// could be persisted here would run it twice.
pub struct ToolBatch {
    calls: Vec<Option<PendingToolCall>>,
    answers: Vec<ToolAnswer>,
}

impl ToolBatch {
    fn new(calls: Vec<PendingToolCall>) -> Self {
        Self {
            calls: calls.into_iter().map(Some).collect(),
            answers: Vec::new(),
        }
    }

    /// The calls still to be answered.
    pub fn open(&self) -> Vec<OpenCall> {
        self.calls
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| {
                let call = slot.as_ref()?;
                Some(match call {
                    PendingToolCall::Execute(call) => OpenCall {
                        index,
                        id: Some(call.id().to_string()),
                        name: call.name().to_string(),
                        arguments: call.arguments(),
                        malformed: false,
                    },
                    PendingToolCall::Malformed(call) => OpenCall {
                        index,
                        id: Some(call.id().to_string()),
                        name: call.name().to_string(),
                        arguments: serde_json::Value::Null,
                        malformed: true,
                    },
                    // `PendingToolCall` is #[non_exhaustive]: a future rig may add a
                    // variant, and this driver must not mistake it for a call it may run.
                    other => OpenCall {
                        index,
                        id: None,
                        name: format!("{other:?}"),
                        arguments: serde_json::Value::Null,
                        malformed: true,
                    },
                })
            })
            .collect()
    }

    /// How many calls of the batch have been answered.
    pub fn answered(&self) -> usize {
        self.answers.len()
    }

    /// Whether every call of the batch has been answered.
    pub fn complete(&self) -> bool {
        self.calls.iter().all(Option::is_none)
    }

    /// The answers recorded so far, drained.
    ///
    /// The driver applies these to the run after each call and checkpoints, so
    /// a crash between calls loses at most the call in flight — never one that
    /// already ran. Draining is what keeps an answer from being applied twice:
    /// rig refuses an answer for a slot that is already answered.
    pub fn take_answers(&mut self) -> Vec<ToolAnswer> {
        std::mem::take(&mut self.answers)
    }

    /// Answer call `index` with a JSON result.
    pub fn answer(&mut self, index: usize, result: serde_json::Value) -> Result<()> {
        self.answer_text(index, result.to_string())
    }

    /// Answer call `index` with text.
    pub fn answer_text(&mut self, index: usize, text: impl Into<String>) -> Result<()> {
        let call = self.take(index, "answer_text")?;
        match call {
            PendingToolCall::Execute(call) => self
                .answers
                .push(call.answer(ToolResult::success(ToolOutput::text(text.into())))),
            PendingToolCall::Malformed(call) => {
                // A malformed call is answered by the invalid-call hook, not by a result.
                self.answers.push(call.answer(None))
            }
            other => {
                return Err(Error::ToolCall {
                    index,
                    reason: format!("this build cannot answer a call of variant {other:?}"),
                });
            }
        }
        Ok(())
    }

    /// Answer call `index` as failed, with `message` as the result the model sees.
    pub fn fail(&mut self, index: usize, message: impl Into<String>) -> Result<()> {
        let call = self.take(index, "fail")?;
        match call {
            PendingToolCall::Execute(call) => self
                .answers
                .push(call.answer(ToolResult::failed(ToolExecutionError::other(message)))),
            PendingToolCall::Malformed(call) => self.answers.push(call.answer(None)),
            other => {
                return Err(Error::ToolCall {
                    index,
                    reason: format!("this build cannot answer a call of variant {other:?}"),
                });
            }
        }
        Ok(())
    }

    /// Answer a malformed call: the tool does not run, and rig tells the model its
    /// arguments were not a JSON object.
    pub fn skip_malformed(&mut self, index: usize) -> Result<()> {
        let call = self.take(index, "skip_malformed")?;
        match call {
            PendingToolCall::Malformed(call) => {
                self.answers.push(call.answer(None));
                Ok(())
            }
            _ => Err(Error::ToolCall {
                index,
                reason: "the call parsed, so it must be executed or failed".to_string(),
            }),
        }
    }

    /// Close the batch and yield the run at the boundary: every call answered.
    ///
    /// This is the one way a run that has executed tools becomes persistable, and it
    /// refuses while a call is unanswered — persisting there would run that call a second
    /// time after a restart.
    pub fn settle(self, run: Run<Unsettled>) -> Result<Checkpoint> {
        if let Some((index, _)) = self
            .calls
            .iter()
            .enumerate()
            .find(|(_, slot)| slot.is_some())
        {
            return Err(Error::OpenToolCall { index });
        }
        let Run { mut inner, .. } = run;
        // Answers the driver already applied one by one are drained from this
        // batch, and rig completed the batch when the last of them landed —
        // applying an empty set to a settled run would be a protocol error, so
        // only what remains unapplied is applied here.
        if !self.answers.is_empty() {
            // rig applies the batch all-or-none; a wrong turn or a foreign answer is refused
            // here rather than committed half way.
            inner.answer_all(self.answers)?;
        }
        Ok(Checkpoint { inner })
    }

    fn take(&mut self, index: usize, action: &'static str) -> Result<PendingToolCall> {
        let calls = self.calls.len();
        let slot = self.calls.get_mut(index).ok_or_else(|| Error::ToolCall {
            index,
            reason: format!("the batch has {calls} calls"),
        })?;
        slot.take().ok_or_else(|| Error::ToolCall {
            index,
            reason: format!("{action} was called twice for this call"),
        })
    }
}

/// A run, in the only form that may be written down.
///
/// Made by [`Run::checkpoint`](Run<Settled>::checkpoint) (a run that has not executed
/// anything yet), by [`Run::checkpoint`](Run<Unsettled>::checkpoint) mid-batch (some
/// calls answered, the rest still open in rig's slots), or by
/// [`ToolBatch::settle`] (a run whose tool batch is closed). Loading one and stepping
/// it re-issues only what has not run: a settled checkpoint's next step is a model
/// call, a mid-batch one's is the still-open tool calls — an answered call is never
/// re-issued, which is what makes per-call checkpointing safe.
#[derive(Debug, Clone)]
pub struct Checkpoint {
    inner: AgentRun,
}

impl Checkpoint {
    /// The checkpoint as the bytes a store keeps.
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string(&self.inner)?)
    }

    /// A checkpoint from the bytes a store kept.
    ///
    /// rig checks its own format version here and refuses a run written by another
    /// version by name, which is the right failure: a run loaded from an older format
    /// would be resumed with defaults filled in.
    pub fn from_json(json: &str) -> Result<Self> {
        let inner: AgentRun = serde_json::from_str(json)?;
        Ok(Self { inner })
    }

    /// Drive the checkpointed run on.
    pub fn into_unsettled(self) -> Run<Unsettled> {
        Run::from_inner(self.inner)
    }

    /// How many model calls the run had made when it was checkpointed.
    pub fn turn(&self) -> usize {
        self.inner.turn()
    }

    /// Whether the checkpointed run had already finished.
    pub fn is_done(&self) -> bool {
        self.inner.is_done()
    }
}
