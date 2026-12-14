//! The tables, as Rust types: one struct per table, describing exactly what
//! `schema/migrations` creates.
//!
//! These are not a second schema. The DDL is the schema; this module is the same shape
//! written in a language that can check a call against it. The rules that keep them one:
//!
//! * **One struct per table, named after it**, with the table's name in [`Conversation::TABLE`]
//!   and its siblings. `crates/tsukuyomi-store/tests/roundtrip.rs` writes and reads every one
//!   of them against a live server, so a struct that names a table the migrations do not
//!   create fails there rather than in production.
//! * **A field's name is its column's name.** There is no `rename` attribute anywhere on
//!   purpose: `pub async fn last_entry_at` is the column `last_entry_at`, and a rename is a
//!   visible diff rather than an invisible one.
//! * **`id: Option<RecordId>`.** `None` means "the database names this row": it is what a
//!   struct being created carries, and what a row that was read back never has. `Some` names
//!   it yourself, which is how a natural key (a conversation's `key`, a place's `address`)
//!   becomes the record id.
//! * **A state is an enum, and the enum is the DDL's union.** They are all
//!   `#[surreal(untagged, rename_all = "snake_case")]`, which is the only derive form that
//!   writes a bare string: the default writes `{ variant: {} }`, which the server refuses for
//!   a `TYPE 'a' | 'b'` column. An unknown value is a decode error, and there is deliberately
//!   no `#[surreal(other)]` fallback: a state the schema does not allow is a bug, not
//!   something to swallow.
//! * **A column that holds an arbitrary payload is `Object` or `Vec<Object>`**, not a named
//!   type wearing a `serde_json::Value` inside it. `arguments`, `result`, `raw_request`,
//!   `attributes` and the parts of `entry.content` are objects because the provider wrote
//!   them; their *shape* is the provider's, and pretending the database knows it would be a
//!   lie the DDL does not tell either.
//! * **A computed column is read-only in practice.** `run.open` and `embedding.kind` are
//!   computed by the database on every write (`VALUE …`), so whatever a struct carries there
//!   is replaced. They are in the structs because a reader wants them.
//!
//! # When a migration and a type disagree
//!
//! Decoding is strict where the DDL is: a field the row does not have decodes to
//! `Value::None`, and a required `String` refuses it (`Expected string, got none`), so a
//! renamed or removed column fails on the first read. A *loosening* — a column that is now
//! optional where the struct says required — fails the same way. The reverse (a struct field
//! that is `Option<T>` against a column that became required) will not fail on decode; the
//! round-trip test covers that by comparing what was written with what came back.

pub mod conversation;
pub mod forms;
pub mod knowledge;
pub mod orchestration;
pub mod trace;

pub use forms::Form;
pub use conversation::{
    Conversation, ConversationKind, Entry, EntryRole, Person, Place, PlaceKind, Run, RunState,
    Step, Summary, ToolCall,
};
pub use knowledge::{
    About, Artifact, ArtifactVisibility, Carried, Cited, Embedding, Memory, MemoryKind,
};
pub use orchestration::{
    Child, ChildOutcome, ChildState, Routine, RoutineRun, RoutineRunResult, Spawned, Timer,
    TimerSetBy, TimerState, Wake, WakeReason, WakeState,
};
pub use trace::{Span, SpanStatus, Trace};

use surrealdb::types::{Datetime, RecordId, SurrealValue};

/// The migration ledger, `schema_migration`: one row per applied file.
///
/// The only table no other type points at. The runner owns it; this type exists so a test can
/// read what the migrations recorded without writing SurrealQL by hand.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct SchemaMigration {
    /// The record id; `None` on a row about to be written.
    pub id: Option<RecordId>,
    /// The file name without its extension, such as `0002_conversation`.
    pub name: String,
    /// sha256 of the file exactly as it was applied.
    pub checksum: String,
    /// When the transaction committed.
    pub applied_at: Datetime,
}

impl SchemaMigration {
    /// The table this type is.
    pub const TABLE: &'static str = "schema_migration";
}
