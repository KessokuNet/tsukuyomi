//! The tsukuyomi agent loop.
//!
//! tsukuyomi is an agent written in Rust. This crate is the part that knows how a turn
//! runs and what must be true about it; it does no I/O of its own beyond a reference
//! file store, and depends on no other tsukuyomi crate.
//!
//! The loop is rig's: [`rig_agent::run::AgentRun`] is a sans-I/O, serde-serializable step
//! machine (`CallModel` → `CallTools` → `CallModel` → … → `Done`), and
//! [`rig_agent::run::prepare::prepare_request`] turns a step into a request with no I/O.
//! Driving it is a few dozen lines, and those lines are here.
//!
//! # The one rule
//!
//! **A run may only be persisted at the post-`CallTools`, pre-`CallModel` boundary.**
//!
//! After a restart rig deliberately re-emits an open step instead of pretending it was
//! answered: it is idempotent so a killed *model* call can simply be issued again. For a
//! *tool* call that is not safe — re-emitting `CallTools` means running the tool a second
//! time, and tools write files, send messages and spend money.
//!
//! [`run`] makes the rule a matter of types rather than of memory: a run in flight
//! ([`run::Run<Unsettled>`]) has no serialized form at all, and the only way back to a
//! boundary ([`run::Checkpoint`]) is [`run::ToolBatch::settle`], which refuses while any
//! call of the batch is unanswered.
//!
//! # The pieces
//!
//! * [`run`] — the typestate wrapper around `AgentRun`, and the checkpoint.
//! * [`model`] — [`model::Model`], one prepared request in, one assistant turn out. A
//!   three-line stub is a valid implementation, so the loop can be tested without a
//!   network.
//! * [`host`] — [`host::ToolHost`], tool definitions as JSON and one call in, one result
//!   out. The tools live outside the loop; this is how the loop reaches them.
//! * [`store`] — [`store::RunStore`], run state and conversation history by conversation
//!   id, plus [`store::FileRunStore`] for tests and single-host use.
//! * [`driver`] — [`driver::Driver`], the loop itself: step, call, answer, checkpoint,
//!   resume.
//! * [`compact`] — [`compact::ContextBudget`] and [`compact::soft`], which shape the history a
//!   run is seeded with to fit the model's window without touching the transcript.

#![forbid(unsafe_code)]

pub mod compact;
pub mod driver;
pub mod error;
pub mod host;
pub mod model;
pub mod run;
pub mod store;
pub mod tool;

pub use compact::{ContextBudget, Plan, Summary, Trimmed, soft};
pub use driver::{
    Compacted, Driver, Events, Fragment, Outcome, SoftCompacted, Status, Steer, Stop,
};
pub use error::{Error, Result};
pub use host::ToolHost;
pub use model::{Delta, Model, ModelReply, Sink};
pub use rig_agent::run::RunSpec;
pub use run::{
    Checkpoint, DEFAULT_MAX_TURNS, Run, RunConfig, Settled, Step, TASK_MAX_TURNS, ToolBatch,
    Unsettled,
};
pub use store::{FileRunStore, RunStore, Stored, TurnState};
pub use tool::{OpenCall, ToolDef};
