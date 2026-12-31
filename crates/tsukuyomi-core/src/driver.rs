//! The loop: step, call, answer, checkpoint, resume.
//!
//! Everything that decides *what* happens is rig's; everything that decides *when it is
//! safe to write down* is [`crate::run`]. What is left for the driver is the order:
//!
//! 1. load the checkpoint for the conversation, or start a run and checkpoint it before
//!    its first model call (a crash then costs a prompt, not the prompt and a call);
//! 2. on [`Step::Model`], ask the [`Model`] — to stream, when the drive has a watcher
//!    ([`Driver::with_events`]), which changes what leaves early and nothing that is
//!    saved; on [`Step::Tools`], run each call through the [`ToolHost`], answer it in
//!    the run, and **save** — after every call, not after the batch — then
//!    [`settle`](crate::run::ToolBatch::settle) the closed batch and save again;
//! 3. on [`Step::Done`], clear the checkpoint, append the turn to the conversation, and
//!    hand back rig's final response.
//!
//! What arrives while a run works can join it ([`Driver::with_steer`]): after a tool batch
//! has run, and before it is settled, the driver asks for anything new and hands it to the
//! model with the batch's last result, so the next model call reads it. That is the one place
//! a run in flight takes input: rig's run has no user message between two model calls, and a
//! tool result is what the model reads next.
//!
//! Two ways a drive stops outside `Done`. A call the caller reserved as its
//! own ([`Driver::with_external_tools`]) is never executed here: the drive
//! checkpoints with the call still open, reports it in
//! [`Outcome::pending`], and the next drive — given its result by call id
//! ([`Driver::drive_with_answers`]) — answers it in the run and settles the
//! batch exactly as an executed call's results settle it. And a drive whose
//! cancel check ([`Driver::with_cancel`]) fires stops at the next boundary:
//! the checkpoint is cleared and the turn is ended without its partial
//! messages, because a cancelled turn is not resumed by whoever speaks next.
//!
//! A call repeated *identically* is not re-run. Within one drive the driver counts the
//! calls it executes by (tool, arguments); the third identical call is answered with a
//! warning the model can read — it has already called that tool with those exact
//! arguments, the result will not change, try something different or answer — instead
//! of executing again, and the drive goes on. Distinct arguments are never counted
//! together, malformed calls are skipped before they count, and a call only its caller
//! answers never reaches the host, so none of those count either. The blindness is
//! deliberate: a tool whose legitimate repeat should see a changed world (polling a
//! `bash curl` until an answer flips) is blocked at its third identical call all the
//! same, because the driver cannot tell polling from looping — the warning says so to
//! the model, which can vary its call (a cache-busting argument, a pause inside one
//! call) or stop. Counting is per drive: a run resumed after a restart counts its new
//! calls again, and the step budget behind the breaker still bounds the whole run.
//!
//! Spending the model-call budget ([`Error::StepLimit`]) ends a drive like a cancel
//! does: the checkpoint is cleared and the partial turn abandoned rather than left to
//! be resumed into the same refusal, and the typed error is returned for the caller to
//! surface or settle by its own lights.
//!
//! A model call that fails ends a drive the same way, recorded as a failure: the
//! checkpoint the boundary save wrote is cleared, the partial turn is abandoned, and
//! the error is returned. Left in flight, that checkpoint would replay the identical
//! refused call at the head of every later turn in the conversation — the wedge of
//! 2026-12-16, where one dead media URL in the history refused every call and the run
//! stayed in flight forever. A crash still resumes from the last saved boundary; only
//! a failure the model itself answered settles.
//!
//! A run that stops anywhere else resumes from the last saved boundary. rig re-issues the
//! model call (safe: it costs tokens), never a tool that already ran (not safe: it is a
//! side effect) — and because the save is per call, that holds inside a batch too: a
//! crash between two calls resumes with the first answered and the rest open.
//!
//! # What the model reads, and what is kept
//!
//! The conversation in the store is the transcript, whole. What a new run is seeded with is a
//! projection of it ([`crate::compact::soft`]), because a conversation outgrows a context
//! window while a transcript does not. Only the seed is projected: a run already in flight
//! carries the history it started with, so a resumed run is not compacted, and the next turn
//! picks it up instead.

use std::collections::{HashMap, HashSet};

use rig_agent::run::{ModelTurnOutcome, response::PromptResponse};
use rig_core::completion::{AssistantContent, CompletionRequest, Message, Usage};

use crate::compact::{self, Summary, Trimmed};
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
    /// Stop immediately after the first tool *call* of the first batch is executed,
    /// answered and checkpointed — mid-batch, with the rest still open. The seam the
    /// two-call offline turn uses to prove a crash there re-runs nothing.
    AfterFirstToolCall,
}

/// How a drive ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The run finished.
    Done,
    /// The run was left in flight, checkpointed: stopped after a tool batch
    /// by [`Stop`], or waiting on a call only its caller can answer (see the
    /// module docs), whose open calls are in [`Outcome::pending`].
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
    /// The calls still open when the drive stopped in flight, oldest first:
    /// what a caller that reserved calls as its own is being asked to answer.
    /// Empty when the drive finished or stopped with nothing outstanding.
    pub pending: Vec<crate::tool::OpenCall>,
    /// What this drive's projection cost the conversation, when it trimmed anything.
    ///
    /// `None` when nothing was trimmed — including a resumed run, which keeps the history it
    /// started with and so cannot be compacted here.
    pub compaction: Option<Trimmed>,
    /// The summary this drive recorded before it started, when soft trimming alone
    /// was not enough to fit the window and a summary made the difference.
    pub summary: Option<Summary>,
    /// Why a needed summary was not recorded, when one was: the summarizer was
    /// asked and failed, answered nothing, or the store refused the row. The
    /// turn ran on the old context either way — a failed summary leaves what
    /// stood intact — and the caller is told rather than left to guess.
    pub summary_error: Option<String>,
}

/// What a manual compaction ([`Driver::compact`]) did.
#[derive(Debug, Clone)]
pub struct Compacted {
    /// The summary recorded, or `None` when there was no span to summarize (a
    /// single message, or no cut that can head the kept tail).
    pub summary: Option<Summary>,
    /// The estimate of the projected context before, in tokens.
    pub before: u64,
    /// The estimate after, in tokens: the same as `before` when nothing was
    /// summarized.
    pub after: u64,
    /// What the summarization call reported, when one was made.
    pub usage: Usage,
}

/// What a manual soft compaction ([`Driver::compact_soft`]) did: one
/// ephemeral [`compact::soft_forced`] pass over the projection, reported.
/// Nothing was recorded — soft stays a derived projection, so the next turn
/// derives the same trimming from the same transcript while the conversation
/// is over its budget, and reads the payloads whole again once it fits.
#[derive(Debug, Clone, Copy)]
pub struct SoftCompacted {
    /// How many tool results the pass replaced with a marker.
    pub results: usize,
    /// The estimate of the projected context before, in tokens.
    pub before: u64,
    /// The estimate after, in tokens: the same as `before` when nothing was
    /// trimmable.
    pub after: u64,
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

/// What arrived while the run worked, as the model is to read it; `None` when nothing did.
pub type Steer<'a> = &'a (dyn Fn() -> Option<String> + Send + Sync);

/// Whether a drive was cancelled from outside, read at every step boundary.
pub type CancelCheck<'a> = &'a (dyn Fn() -> bool + Send + Sync);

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
    /// Where messages that arrived during the run come from, read at each tool batch.
    pub steer: Option<Steer<'a>>,
    /// Names of calls only the caller answers: never executed here, they
    /// suspend the drive (see the module docs). Empty in every drive that
    /// answers its own calls as before.
    pub external: &'a [String],
    /// Who may cancel the drive from outside, asked at every step boundary
    /// and before every tool call. `None` is never cancelled.
    pub cancel: Option<CancelCheck<'a>>,
}

impl<'a> Driver<'a> {
    /// A driver over its three parts.
    pub fn new(model: &'a dyn Model, host: &'a dyn ToolHost, store: &'a dyn RunStore) -> Self {
        Self {
            model,
            host,
            store,
            events: None,
            steer: None,
            external: &[],
            cancel: None,
        }
    }

    /// The same driver, asking `steer` after every tool batch for what arrived meanwhile.
    ///
    /// What it gives is added to the batch's last result, so it is saved with the batch at the
    /// boundary and read by the next model call; a resumed run has it as any result.
    pub fn with_steer(mut self, steer: Steer<'a>) -> Self {
        self.steer = Some(steer);
        self
    }

    /// The same driver, streaming each model call's fragments to `events`.
    ///
    /// Streaming is an extra channel, not a different loop: the checkpoints, the saves and
    /// the final response are those of [`Driver::drive`] without it.
    pub fn with_events(mut self, events: Events<'a>) -> Self {
        self.events = Some(events);
        self
    }

    /// The same driver, reserving the calls named `names` for its caller.
    ///
    /// A reserved call is never handed to the [`ToolHost`]: reaching one
    /// without its result in hand stops the drive, checkpointed with the
    /// call still open, and reports every call still open in
    /// [`Outcome::pending`]. Resuming with [`Driver::drive_with_answers`]
    /// answers them by call id in the run itself, so the batch settles and
    /// the next model call reads the caller's results as any tool's.
    pub fn with_external_tools(mut self, names: &'a [String]) -> Self {
        self.external = names;
        self
    }

    /// The same driver, cancellable from outside: `check` is asked at every
    /// step boundary and before every tool call, and a cancelled drive
    /// clears its checkpoint and ends the turn without its partial messages
    /// rather than leaving a run for the next arrival to resume.
    pub fn with_cancel(mut self, check: CancelCheck<'a>) -> Self {
        self.cancel = Some(check);
        self
    }

    /// Clear the run in flight for `conversation`, if one is checkpointed,
    /// without driving it: answers whether there was one. The cancelled
    /// turn's partial messages are not appended — the transcript stands as
    /// it was before the turn, exactly as a drive cancelled at a boundary
    /// leaves it. This is for a run nobody is driving right now (one left
    /// waiting on its caller, or by a process that stopped); a drive that
    /// is running is cancelled through [`Driver::with_cancel`].
    pub async fn cancel_run(&self, conversation: &str) -> Result<bool> {
        let stored = self.store.load(conversation).await?;
        if stored.run.is_none() {
            return Ok(false);
        }
        self.store
            .save(conversation, TurnState::finished(&stored.messages))
            .await?;
        Ok(true)
    }

    /// Compact `conversation` now: summarize the span before the kept tail and
    /// record it, so the next drive reads summary + recent entries.
    ///
    /// The manual trigger beside the automatic one in [`Driver::drive`]: it is
    /// forced, because the caller asked — even a conversation that fits the kept
    /// tail is summarized, keeping only the newest cut's tail verbatim. A
    /// conversation with a run in flight is refused: compaction happens between
    /// turns, never across one. The transcript is not written here at all, so
    /// nothing is lost or reordered however the call ends: a failed summary is
    /// an error and the old context stands untouched.
    pub async fn compact(
        &self,
        conversation: &str,
        budget: &compact::ContextBudget,
    ) -> Result<Compacted> {
        let stored = self.store.load(conversation).await?;
        if stored.run.is_some() {
            return Err(Error::Unsupported {
                what: "compacting a conversation while its turn is in flight",
            });
        }
        let before = compact::estimate(&compact::projected(
            &stored.messages,
            stored.summary.as_ref(),
        ));
        match self
            .summarize_new(&stored.messages, stored.summary.as_ref(), budget, true)
            .await?
        {
            None => Ok(Compacted {
                summary: None,
                before,
                after: before,
                usage: Usage::default(),
            }),
            Some((summary, usage)) => {
                let after = summary.after;
                self.store.record_summary(conversation, &summary).await?;
                Ok(Compacted {
                    summary: Some(summary),
                    before,
                    after,
                    usage,
                })
            }
        }
    }

    /// Soft-compact `conversation` now: run the ephemeral forced soft pass
    /// ([`compact::soft_forced`]) over its projection and report what it did —
    /// every trimmable old tool result replaced with a marker even when the
    /// projected context already fits `budget`, newest `keep_recent` kept,
    /// failures never trimmed. No model call, no summary, and nothing recorded:
    /// the transcript is not written here at all (it is only read), so this is
    /// the pass a turn applies before it starts, asked for on demand and
    /// answered with its [`Trimmed`] numbers. A conversation with a run in
    /// flight is refused exactly as in [`Driver::compact`].
    pub async fn compact_soft(
        &self,
        conversation: &str,
        budget: &compact::ContextBudget,
    ) -> Result<SoftCompacted> {
        let stored = self.store.load(conversation).await?;
        if stored.run.is_some() {
            return Err(Error::Unsupported {
                what: "compacting a conversation while its turn is in flight",
            });
        }
        let mut projected = compact::projected(&stored.messages, stored.summary.as_ref());
        let trimmed = compact::soft_forced(&mut projected, budget);
        Ok(SoftCompacted {
            results: trimmed.results,
            before: trimmed.before,
            after: trimmed.after,
        })
    }

    /// The summary the next span of `messages` needs, and what asking cost:
    /// `Ok(None)` when there is nothing to summarize, `Err` when the model
    /// was asked and failed — the distinction a caller reports differently.
    async fn summarize_new(
        &self,
        messages: &[Message],
        previous: Option<&Summary>,
        budget: &compact::ContextBudget,
        force: bool,
    ) -> Result<Option<(Summary, Usage)>> {
        let planned = if force {
            compact::plan_forced(messages, previous, budget.keep_recent_tokens)
        } else {
            compact::plan(messages, previous, budget.keep_recent_tokens)
        };
        let Some(plan) = planned else {
            return Ok(None);
        };
        let before = compact::estimate(&compact::projected(messages, previous));
        let (text, usage) = self
            .summarize_span(&messages[plan.from..plan.through], previous, budget)
            .await?;
        let mut summary = Summary {
            text,
            from: plan.from,
            through: plan.through,
            before,
            after: 0,
        };
        summary.after = compact::estimate(&compact::projected(messages, Some(&summary)));
        Ok(Some((summary, usage)))
    }

    /// One summarization call over `span`: the span serialized as a transcript,
    /// fitted to the window by dropping its oldest lines (saying so in the
    /// request, as the reader of the summary is told), answered in the
    /// shape [`compact::SUMMARY_SHAPE`] asks for. An empty answer is a
    /// failure, not a summary: folding a span into nothing would lose it
    /// silently.
    async fn summarize_span(
        &self,
        span: &[Message],
        previous: Option<&Summary>,
        budget: &compact::ContextBudget,
    ) -> Result<(String, Usage)> {
        let head = previous.map(|earlier| format!("[Earlier summary]: {}", earlier.text));
        let mut lines = compact::serialize(span);
        let asked = |lines: &[String], dropped: usize| {
            let note = if dropped == 0 {
                String::new()
            } else {
                format!(
                    "_Note: the oldest {dropped} lines of this conversation did not fit \
                     the context window of the model summarizing it and were left out \
                     of its input, so this summary may be missing earlier history._\n\n"
                )
            };
            let mut body = String::new();
            if let Some(head) = &head {
                body.push_str(head);
                body.push('\n');
            }
            body.push_str(&lines.join("\n"));
            format!(
                "<conversation>\n{note}{body}\n</conversation>\n\n{}",
                compact::SUMMARY_SHAPE
            )
        };
        let mut dropped = 0;
        while lines.len() > 1 && (asked(&lines, dropped).len() as u64) / 4 > budget.limit() {
            lines.remove(0);
            dropped += 1;
        }
        let request =
            CompletionRequest::new(asked(&lines, dropped)).preamble(compact::SUMMARY_SYSTEM);
        let reply = self.model.complete(request).await?;
        let text: String = reply
            .content
            .iter()
            .filter_map(|content| match content {
                AssistantContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect();
        let text = text.trim().to_string();
        if text.is_empty() {
            return Err(Error::Model(
                "the summarizer answered with no text, so nothing was compacted".to_string(),
            ));
        }
        Ok((text, reply.usage))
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
        self.drive_with_answers(conversation, config, prompt, stop, &[])
            .await
    }

    /// [`Driver::drive`] with answers for calls a suspended run is waiting
    /// on: `(call id, result text)` pairs, as the caller who reserved those
    /// calls ([`Driver::with_external_tools`]) ran them.
    ///
    /// An answer is applied to its call in the run itself, at the batch
    /// boundary and checkpointed per call like any executed call's result,
    /// so a crash after it lands never asks for it twice. Answers for calls
    /// no run is waiting on are refused by name rather than dropped: the
    /// drive that resumes has somewhere to put them or it has not, and
    /// silently reading them as chat would lose the result the model is
    /// owed.
    pub async fn drive_with_answers(
        &self,
        conversation: &str,
        config: &RunConfig,
        prompt: impl Into<Message>,
        stop: Stop,
        answers: &[(String, String)],
    ) -> Result<Outcome> {
        self.drive_with_history(conversation, config, Vec::new(), prompt, stop, answers)
            .await
    }

    /// [`Driver::drive_with_answers`] with a history to seed a fresh run
    /// from: `seed` stands in for the transcript the store keeps, for a
    /// conversation that has none in flight — a stateless surface replaying
    /// the turns its sender already holds. The seed goes through the same
    /// projection (summary, trimming) a stored transcript does, and is
    /// saved as the transcript this turn appends to. A run the store does
    /// hold in flight ignores it: a resumed run carries its own prompt,
    /// and the conversation's earlier turns come from the store.
    pub async fn drive_with_history(
        &self,
        conversation: &str,
        config: &RunConfig,
        seed: Vec<Message>,
        prompt: impl Into<Message>,
        stop: Stop,
        answers: &[(String, String)],
    ) -> Result<Outcome> {
        let stored = self.store.load(conversation).await?;
        if stored.run.is_none() && !answers.is_empty() {
            let ids: Vec<&str> = answers.iter().map(|(id, _)| id.as_str()).collect();
            return Err(Error::Tool(format!(
                "tool results arrived for {} but no run is waiting for them",
                ids.join(", ")
            )));
        }
        let mut answered_ids: HashSet<String> = HashSet::new();
        // The transcript, whole: the seed when one was given for a fresh
        // run, else what the store keeps — and what this turn is appended
        // to. Leaked tool markup in already-stored answers is stripped on
        // the way in, so it neither reaches the model again nor survives
        // the next save.
        let mut history = if stored.run.is_none() && !seed.is_empty() {
            seed
        } else {
            stored.messages
        };
        clean_assistant_texts(&mut history);
        let (resumed, mut run, compaction, summary, summary_error) = match stored.run {
            Some(checkpoint) => {
                // The resuming process's tier, re-applied like every other
                // setting on resume: the budget baked into the checkpoint was
                // the starter's choice, and either process may be the one
                // that changed the tier since.
                let run = checkpoint.into_unsettled();
                let run = match config.max_turns {
                    Some(max_turns) => run.max_turns(max_turns),
                    None => run,
                };
                (true, run, None, None, None)
            }
            None => {
                // What the model reads: the same conversation, shaped to fit the window —
                // a summary in force first, then soft trimming of what it kept. The
                // history kept beside it is the transcript, untrimmed.
                let summary = stored.summary.clone();
                let mut projected = compact::projected(&history, summary.as_ref());
                let mut trimmed = config
                    .budget
                    .map(|budget| compact::soft(&mut projected, &budget));
                // The conversation no longer fits verbatim: ask the model to turn
                // the page. Once per drive, before the run starts — never
                // mid-turn, where the history in flight is rig's. A failure
                // leaves the old context standing and the turn runs on the
                // trimmed copy, told why. The decision is taken first, on a
                // copied budget, so the arm may assign `trimmed` (a match
                // scrutinee borrowing it would forbid the assignment; a pattern
                // binding of the same name would shadow it).
                //
                // `before`, not `after`: `soft` trims until the projection fits,
                // so asking it afterwards makes this branch unreachable and sends
                // the conversation at the brim of the window instead of
                // compacting it — which wedges a conversation whose real token
                // count sits above the estimate the budget is measured in.
                let budget = config.budget;
                let needs_summary = matches!(
                    (budget, &trimmed),
                    (Some(budget), Some(current)) if current.before > budget.limit()
                );
                let (recorded, failed) = if needs_summary {
                    let budget = budget.expect("checked by needs_summary");
                    match self
                        .summarize_new(&history, summary.as_ref(), &budget, false)
                        .await
                    {
                        Ok(Some((new, _usage))) => {
                            match self.store.record_summary(conversation, &new).await {
                                Ok(()) => {
                                    projected = compact::projected(&history, Some(&new));
                                    trimmed = Some(compact::soft(&mut projected, &budget));
                                    (Some(new), None)
                                }
                                Err(error) => (None, Some(error.to_string())),
                            }
                        }
                        Ok(None) => (None, None),
                        Err(error) => (None, Some(error.to_string())),
                    }
                } else {
                    (None, None)
                };
                let settled = Run::start(prompt).with_history(projected);
                let settled = match config.max_turns {
                    Some(max_turns) => settled.max_turns(max_turns),
                    None => settled,
                };
                let checkpoint = settled.checkpoint();
                // The boundary before the first model call: a run exists, nothing has been
                // asked, and nothing has been done.
                self.store
                    .save(conversation, TurnState::in_flight(&checkpoint, &history))
                    .await?;
                (
                    false,
                    checkpoint.into_unsettled(),
                    trimmed.filter(Trimmed::any),
                    recorded,
                    failed,
                )
            }
        };

        let mut model_calls = 0;
        let mut tool_batches = 0;
        // Calls this drive has attempted, by (tool, canonical arguments):
        // the loop breaker's memory (see the module docs). Fresh per drive —
        // a resumed run counts only what this process executes.
        let mut attempted: HashMap<(String, String), usize> = HashMap::new();
        loop {
            if self.cancel.is_some_and(|check| check()) {
                let error = run.cancel("cancelled by the client");
                self.store
                    .save(conversation, TurnState::finished(&history))
                    .await?;
                return Err(error);
            }
            let step = match run.step(config) {
                Ok(step) => step,
                Err(error @ Error::StepLimit { .. }) => {
                    // Budget spent: settle, don't dangle. No batch is open
                    // here — rig refuses the *next model call*, after the
                    // last batch settled and saved — so what is abandoned is
                    // the partial turn, exactly as a cancel abandons it: the
                    // checkpoint is cleared and the transcript stands as it
                    // was before the turn, never resumed into the same
                    // refusal. (Left open at the spent budget — as happened
                    // live on 2026-12-14 — the checkpoint's own budget
                    // refuses every later turn in this conversation forever
                    // until someone marks the run done by hand; the budget
                    // is baked into the checkpoint, so no resumed run can
                    // ever proceed. This is the one terminal error that
                    // must settle finished rather than stay resumable.)
                    // The typed error still reaches the caller, whose
                    // problem it now is to say so.
                    self.store
                        .save(conversation, TurnState::finished(&history))
                        .await?;
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            match step {
                Step::Model { turn: _, request } => {
                    model_calls += 1;
                    let reply = match self.events {
                        None => self.model.complete(*request).await,
                        Some(events) => {
                            let call = model_calls;
                            let sink = move |delta| events(Fragment { call, delta });
                            self.model.stream(*request, &sink).await
                        }
                    };
                    let reply = match reply {
                        Ok(reply) => reply,
                        Err(error) => {
                            // The model refused the call (a provider 400, a dead
                            // media URL in the history it was handed): settle the
                            // run failed rather than leave it in flight. The
                            // boundary save above put a checkpoint on disk before
                            // this call, and a resumed drive re-issues the identical
                            // call into the identical refusal — every later turn in
                            // this conversation would fail the same way, forever,
                            // with the run holding its one slot (the 2026-12-16
                            // wedge). The partial turn is abandoned exactly as a
                            // cancel abandons it, the conversation stands as it was
                            // before the turn, and the typed error still reaches
                            // the caller. A crash between saves is the other case
                            // and still resumes: nothing was refused, nothing
                            // settled.
                            let why = error.to_string();
                            self.store
                                .save(conversation, TurnState::failed(&history, &why))
                                .await?;
                            return Err(error);
                        }
                    };
                    match run.accept(reply)? {
                        ModelTurnOutcome::Continue { .. } => {}
                        // The model called a tool it was not offered, or a name
                        // the registry no longer has (a renamed MCP tool, say).
                        // Answer it as a failed call the model can read rather
                        // than failing the turn: skipping records a synthetic
                        // result and suppresses the turn's other calls, so the
                        // model retries from an explicit refusal.
                        outcome @ ModelTurnOutcome::NeedsResolution(_) => {
                            let mut outcome = outcome;
                            loop {
                                match outcome {
                                    ModelTurnOutcome::NeedsResolution(context) => {
                                        let reason = format!(
                                            "`{}` is not a tool you can call here; it was not run.",
                                            context.tool_name
                                        );
                                        outcome = run.skip_invalid_tool_call(reason)?;
                                    }
                                    ModelTurnOutcome::Continue { .. } => break,
                                    other => {
                                        return Err(Error::Unsupported {
                                            what: match other {
                                                ModelTurnOutcome::TurnRetried => {
                                                    "a retried or repaired turn"
                                                }
                                                _ => "an unsupported model-turn outcome",
                                            },
                                        });
                                    }
                                }
                            }
                        }
                        _ => {
                            return Err(Error::Unsupported {
                                what: "a retried or repaired turn",
                            });
                        }
                    }
                }
                Step::Tools(mut batch) => {
                    tool_batches += 1;
                    let calls = batch.open();
                    let total = calls.len();
                    for (position, call) in calls.iter().enumerate() {
                        if self.cancel.is_some_and(|check| check()) {
                            let error = run.cancel("cancelled by the client");
                            self.store
                                .save(conversation, TurnState::finished(&history))
                                .await?;
                            return Err(error);
                        }
                        if call.malformed {
                            batch.skip_malformed(call.index)?;
                        } else if self.external.contains(&call.name) {
                            // A call only the caller can answer: with its result in
                            // hand, answer it in the run like any executed call;
                            // without it, stop here — checkpointed with this call
                            // still open — and hand the open calls back. The next
                            // drive answers them by id and settles the batch, so no
                            // call runs twice and none is answered by the wrong
                            // hands.
                            match answers
                                .iter()
                                .find(|(id, _)| call.id.as_deref() == Some(id.as_str()))
                            {
                                Some((id, output)) => {
                                    answered_ids.insert(id.clone());
                                    batch.answer_text(call.index, output.clone())?;
                                }
                                None => {
                                    let checkpoint = run.checkpoint();
                                    self.store
                                        .save(
                                            conversation,
                                            TurnState::in_flight(&checkpoint, &history),
                                        )
                                        .await?;
                                    return Ok(Outcome {
                                        resumed,
                                        status: Status::Suspended,
                                        model_calls,
                                        tool_batches,
                                        response: None,
                                        pending: calls[position..].to_vec(),
                                        compaction,
                                        summary,
                                        summary_error,
                                    });
                                }
                            }
                        } else {
                            // The loop breaker: the third identical call in
                            // this drive is answered, not executed. Counting
                            // attempts (executed or blocked) makes the warning
                            // tell the truth on every repeat: N is how many
                            // times the model already made this exact call.
                            // Blind by design — a legitimate repeat that
                            // should re-execute because the world changed
                            // (polling `bash curl`) is blocked here too; the
                            // warning is the model's way out, and varying the
                            // call is always available to it.
                            let key = tool_call_key(&call.name, &call.arguments);
                            let prior = attempted.get(&key).copied().unwrap_or(0);
                            attempted.insert(key, prior + 1);
                            if prior >= 2 {
                                let warning = loop_warning(&call.name, prior);
                                // What arrived while the tools ran rides on
                                // the last result, blocked or not.
                                let arrived = if position + 1 == total {
                                    self.steer.map(|steer| steer()).flatten()
                                } else {
                                    None
                                };
                                match arrived {
                                    None => batch.answer_text(call.index, warning)?,
                                    Some(arrived) => batch.answer_text(
                                        call.index,
                                        format!(
                                            "{warning}\n\n[arrived while you worked]\n{arrived}"
                                        ),
                                    )?,
                                }
                            } else {
                                // A tool that fails is a fact the model should see, not a dead
                                // run: the failure becomes the call's result.
                                let result = self.host.execute(&call.name, &call.arguments).await;
                                // What arrived while the tools ran rides on the last result.
                                let arrived = if position + 1 == total {
                                    self.steer.map(|steer| steer())
                                } else {
                                    None
                                };
                                let arrived = arrived.flatten();
                                match (result, arrived) {
                                    (Ok(result), None) => batch.answer(call.index, result)?,
                                    (Err(error), None) => {
                                        batch.fail(call.index, error.to_string())?
                                    }
                                    (Ok(result), Some(arrived)) => batch.answer_text(
                                        call.index,
                                        format!(
                                            "{result}\n\n[arrived while you worked]\n{arrived}"
                                        ),
                                    )?,
                                    (Err(error), Some(arrived)) => batch.fail(
                                        call.index,
                                        format!("{error}\n\n[arrived while you worked]\n{arrived}"),
                                    )?,
                                }
                            }
                        }
                        // Answer in rig, then save — after this call, before the next.
                        // A crash here resumes mid-batch with this call answered, so its
                        // effect happens once; the calls after it have not run yet.
                        for answer in batch.take_answers() {
                            run.apply_answer(answer)?;
                        }
                        let checkpoint = run.checkpoint();
                        self.store
                            .save(conversation, TurnState::in_flight(&checkpoint, &history))
                            .await?;
                        if stop == Stop::AfterFirstToolCall && tool_batches == 1 && position == 0 {
                            return Ok(Outcome {
                                resumed,
                                status: Status::Suspended,
                                model_calls,
                                tool_batches,
                                response: None,
                                pending: calls[position + 1..].to_vec(),
                                compaction,
                                summary,
                                summary_error,
                            });
                        }
                    }
                    let checkpoint = batch.settle(run)?;
                    // The boundary the store exists for: the tools have run, so the run may
                    // be written down; the conversation is unchanged, and is written with it
                    // so that the pair is never half of one save.
                    self.store
                        .save(conversation, TurnState::in_flight(&checkpoint, &history))
                        .await?;
                    if tool_batches == 1 && answers.iter().any(|(id, _)| !answered_ids.contains(id))
                    {
                        let waiting: Vec<&str> = answers
                            .iter()
                            .filter(|(id, _)| !answered_ids.contains(id))
                            .map(|(id, _)| id.as_str())
                            .collect();
                        return Err(Error::Tool(format!(
                            "tool results arrived for calls this run did not ask \
                             about: {}",
                            waiting.join(", ")
                        )));
                    }
                    if stop == Stop::AfterFirstToolBatch && tool_batches == 1 {
                        return Ok(Outcome {
                            resumed,
                            status: Status::Suspended,
                            model_calls,
                            tool_batches,
                            response: None,
                            pending: Vec::new(),
                            compaction,
                            summary,
                            summary_error,
                        });
                    }
                    run = checkpoint.into_unsettled();
                }
                Step::Done(response) => {
                    if answers.iter().any(|(id, _)| !answered_ids.contains(id)) {
                        return Err(Error::Tool(
                            "tool results arrived for calls this run did not ask about".to_string(),
                        ));
                    }
                    // The end of a turn, in one save: the run in flight is cleared and the
                    // turn is appended, because either alone is a bug — a cleared run with
                    // no messages loses the turn, and messages without a cleared run
                    // replay it.
                    let mut response = *response;
                    clean_assistant_texts(&mut response.messages);
                    for part in &mut response.content {
                        if let AssistantContent::Text(text) = part {
                            text.text = strip_leaked_tool_markup(&text.text);
                        }
                    }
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
                        response: Some(response),
                        pending: Vec::new(),
                        compaction,
                        summary,
                        summary_error,
                    });
                }
            }
        }
    }
}

/// The loop breaker's identity for one call: the tool's name and its arguments
/// canonicalized, so the same call written with its object keys in another
/// order is still the same call. Array order is the model's meaning, kept.
fn tool_call_key(name: &str, arguments: &serde_json::Value) -> (String, String) {
    (name.to_string(), normalized(arguments).to_string())
}

/// `value` with every object's keys in sorted order, recursively.
fn normalized(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            serde_json::Value::Object(
                keys.into_iter()
                    .map(|key| (key.clone(), normalized(&map[key])))
                    .collect(),
            )
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(normalized).collect())
        }
        other => other.clone(),
    }
}

/// What a blocked call is answered with (`prior` identical calls came before it
/// in this drive). Text the model reads as the call's result, indistinguishable
/// in shape from a tool returning it — only the words are the driver's.
fn loop_warning(name: &str, prior: usize) -> String {
    format!(
        "Loop detected: you have already called `{name}` with exactly these arguments \
         {prior} times in this turn, and it will not be run again — repeating it will \
         not change the result. Try something different, change the arguments, or answer."
    )
}

/// Tool-call markup a provider can leak into plain assistant text: the model
/// emits its call in a markup dialect, the harness takes the structured
/// calls, and an orphan closing tag is left at the end of the text
/// (`</rfl:parameter>` in prod, 2026-12-14 — ~35% of turns, self-perpetuating
/// once stored because the next turn reads it back and mimics it). Stripped
/// only from the *end* of a text part: a mention mid-text is the model's own
/// words and stays.
fn strip_leaked_tool_markup(text: &str) -> String {
    const LEAKED: [&str; 5] = [
        "</rfl:parameter>",
        "</parameter>",
        "</invoke>",
        "</function_calls>",
        "</tool_call>",
    ];
    let mut rest = text;
    let mut stripped = false;
    loop {
        let trimmed = rest.trim_end();
        let Some(tag) = LEAKED.iter().find(|tag| trimmed.ends_with(**tag)) else {
            // Nothing (more) leaked at the end: hand back the trimmed text
            // if we stripped, else the original untouched.
            return if stripped {
                trimmed.to_owned()
            } else {
                rest.to_owned()
            };
        };
        stripped = true;
        rest = &trimmed[..trimmed.len() - tag.len()];
    }
}

/// [`strip_leaked_tool_markup`] over every assistant text part in `messages`.
fn clean_assistant_texts(messages: &mut [Message]) {
    for message in messages {
        if let Message::Assistant(assistant) = message {
            for part in &mut assistant.content {
                if let AssistantContent::Text(text) = part {
                    text.text = strip_leaked_tool_markup(&text.text);
                }
            }
        }
    }
}

#[cfg(test)]
mod leakage_tests {
    use super::strip_leaked_tool_markup;

    #[test]
    fn leaked_tool_markup_is_stripped_from_the_end_only() {
        // Regression pin (prod, 2026-12-14): answers ended with a stray
        // `</rfl:parameter>` line, persisted, and were mimicked back.
        assert_eq!(strip_leaked_tool_markup("done\n</rfl:parameter>"), "done");
        assert_eq!(strip_leaked_tool_markup("done</rfl:parameter>"), "done");
        assert_eq!(strip_leaked_tool_markup("done\n</rfl:parameter>\n"), "done");
        assert_eq!(
            strip_leaked_tool_markup("done\n</invoke></function_calls>"),
            "done"
        );
        // Mentions mid-text are the model's own words and stay.
        let mention = "the tag </rfl:parameter> appears in logs\nnext line";
        assert_eq!(strip_leaked_tool_markup(mention), mention);
        // Nothing leaked: the text is returned byte-for-byte.
        assert_eq!(
            strip_leaked_tool_markup("plain answer\n\n"),
            "plain answer\n\n"
        );
    }
}
