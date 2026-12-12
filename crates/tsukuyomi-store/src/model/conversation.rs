//! The loop, as types: what a conversation is made of, and what a run costs.
//!
//! Mirrors `database/schema/0002_conversation.surql` and `0007_arrival.surql`.

use surrealdb::types::{Datetime, Object, RecordId, SurrealValue};

/// `place` — a chat surface place: a channel, a dm, a group, a thread, the terminal.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Place {
    pub id: Option<RecordId>,
    /// The full address, such as `discord:#1472633405316268043`; unique.
    pub address: String,
    pub channel: String,
    pub kind: PlaceKind,
    pub name: Option<String>,
    pub description: Option<String>,
    pub at: Datetime,
}

impl Place {
    pub const TABLE: &'static str = "place";
}

/// `place.kind` in the DDL's own words.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum PlaceKind {
    Channel,
    Dm,
    Group,
    Thread,
    Terminal,
    Web,
}

/// `person` — one platform identity, as an address.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Person {
    pub id: Option<RecordId>,
    pub address: String,
    pub channel: String,
    pub name: Option<String>,
    pub real_name: Option<String>,
    /// `None` when the platform did not say.
    pub bot: Option<bool>,
    pub at: Datetime,
}

impl Person {
    pub const TABLE: &'static str = "person";
}

/// `conversation` — the id the loop is driven by, and the surface it belongs to.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Conversation {
    pub id: Option<RecordId>,
    /// Exactly the string `RunStore::load` takes; unique.
    pub key: String,
    pub kind: ConversationKind,
    pub place: Option<RecordId>,
    pub person: Option<RecordId>,
    /// A thread or side conversation continuing another.
    pub parent: Option<RecordId>,
    pub title: Option<String>,
    /// Kept by the write path, so listing does not count rows.
    pub entry_count: i64,
    pub last_entry_at: Option<Datetime>,
    /// The unread cursor: entries with `seq` below it have been read by a turn.
    pub read_seq: i64,
    pub created_at: Datetime,
    pub updated_at: Datetime,
}

impl Conversation {
    pub const TABLE: &'static str = "conversation";
}

/// `conversation.kind`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum ConversationKind {
    Channel,
    Thread,
    Dm,
    Group,
    Child,
    Offline,
    Terminal,
}

/// `run` — one drive of the loop: the checkpoint in flight, then what it cost.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Run {
    pub id: Option<RecordId>,
    pub conversation: RecordId,
    pub state: RunState,
    /// Computed by the database: the conversation while this run is in flight, else `None`.
    /// The unique index on it is the "one run in flight per conversation" rule.
    pub open: Option<RecordId>,
    /// rig's `AgentRun` as rig serialized it; opaque here on purpose.
    pub checkpoint: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub turns: i64,
    /// How many times a later process resumed it.
    pub resumes: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub cached_input_tokens: i64,
    pub stop_reason: Option<String>,
    pub error: Option<String>,
    pub started_at: Datetime,
    pub updated_at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl Run {
    pub const TABLE: &'static str = "run";
}

/// `run.state`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum RunState {
    InFlight,
    Done,
    Failed,
    Cancelled,
    Suspended,
}

/// `entry` — one message of a conversation's transcript.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Entry {
    pub id: Option<RecordId>,
    pub conversation: RecordId,
    /// The run that produced or consumed this message.
    pub run: Option<RecordId>,
    /// For an assistant message, the call that produced it; for a tool message, the call that
    /// asked for it.
    pub step: Option<RecordId>,
    /// Position in the conversation, from 0; unique per conversation.
    pub seq: i64,
    pub role: EntryRole,
    /// The flattened text, empty of tool parts.
    pub text: Option<String>,
    /// rig's content parts, verbatim: `[{type:"text",text:…},{type:"tool_call",…}]`.
    pub content: Vec<Object>,
    /// What the message carried beside its role and parts, as one opaque object.
    ///
    /// rig 0.47's `AssistantMessage` puts an assistant turn's origin (the wire, provider and
    /// model, whose sameness rule decides whether the provider's items replay) and its stop
    /// reason here. The schema names neither field on purpose: this is the library's payload,
    /// and `crate::transcript` is the only code that reads it.
    pub extra: Option<Object>,
    /// The platform's id for an arrival; with the conversation, the dedupe key. `None` for
    /// what the loop wrote.
    pub message_id: Option<String>,
    /// Who sent an arrival, when the platform vouches for it.
    pub sender: Option<RecordId>,
    pub at: Datetime,
}

impl Entry {
    pub const TABLE: &'static str = "entry";
}

/// `entry.role`.
#[derive(SurrealValue, Debug, Clone, Copy, PartialEq, Eq)]
#[surreal(untagged, rename_all = "snake_case")]
pub enum EntryRole {
    System,
    User,
    Assistant,
    Tool,
}

/// `step` — one model call: who answered, for how many tokens, in how long.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Step {
    pub id: Option<RecordId>,
    pub run: RecordId,
    /// Denormalised from `run`, so a per-conversation export is one indexed read.
    pub conversation: RecordId,
    pub turn: i64,
    pub provider: String,
    pub model: String,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub total_tokens: i64,
    pub cached_input_tokens: i64,
    pub stop_reason: Option<String>,
    pub latency_ms: Option<i64>,
    pub request_messages: i64,
    pub tools_offered: i64,
    pub raw_request: Option<Object>,
    pub raw_response: Option<Object>,
    pub error: Option<String>,
    pub at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl Step {
    pub const TABLE: &'static str = "step";
}

/// `tool_call` — one call of a tool batch, with what it was given and what it returned.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub id: Option<RecordId>,
    pub step: RecordId,
    /// Denormalised from `step`: every tool call of a run, in order.
    pub run: RecordId,
    /// The call's index in its batch, from 0.
    pub position: i64,
    /// Which tool host served it: a socket name, a machine, or `<server>.<tool>`.
    pub host: String,
    pub name: String,
    /// The arguments the model sent; `{}` when the call was malformed.
    pub arguments: Object,
    /// The structured result, when the tool returned one.
    pub result: Option<Object>,
    /// The text form the model actually read, including a failure message.
    pub result_text: Option<String>,
    pub ok: bool,
    pub error: Option<String>,
    pub malformed: bool,
    pub duration_ms: Option<i64>,
    pub at: Datetime,
    pub ended_at: Option<Datetime>,
}

impl ToolCall {
    pub const TABLE: &'static str = "tool_call";
}

/// `summary` — one summary compaction: the entry span it replaced, in the
/// conversation it replaced it for, becoming the head of the projected
/// context (database/schema/0022_summary.surql).
///
/// The entries it covers stay in `entry`, whole and in order; this row is
/// what says they have been summarized, and from where the next summary
/// starts (`from_seq` is the previous row's `through_seq`).
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Summary {
    pub id: Option<RecordId>,
    pub conversation: RecordId,
    /// The first entry the summarized span covers: 0 for the first summary,
    /// the previous summary's `through_seq` for every one after.
    pub from_seq: i64,
    /// The first entry still sent verbatim; the span is `from_seq..through_seq`.
    pub through_seq: i64,
    /// The summary text, as the model wrote it.
    pub text: String,
    /// The estimated tokens of the projected context before this summary.
    pub tokens_before: i64,
    /// The estimated tokens after it, summary plus kept tail.
    pub tokens_after: i64,
    /// The model that wrote the summary, when the writer named it.
    pub model: Option<String>,
    pub at: Datetime,
}

impl Summary {
    pub const TABLE: &'static str = "summary";
}
