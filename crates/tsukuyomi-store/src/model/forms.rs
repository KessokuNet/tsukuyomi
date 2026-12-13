//! Runtime-created forms, as types: what a `form:<name>` button opens when
//! the database has the form (0030).
//!
//! Mirrors `database/schema/0030_forms.surql`. [`crate::Forms`] is the writer
//! and reader; the Discord platform reads the modal text through its own
//! seam and never this type.

use surrealdb::types::{Datetime, RecordId, SurrealValue};

/// `form` — a form created at runtime, overriding the shipped folder file of
/// the same name.
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Form {
    pub id: Option<RecordId>,
    /// The name of the form, as a `form:<name>` button names it; unique, and
    /// the record key, so a re-put edits the one row.
    pub name: String,
    /// Modal data as JSON text (a `title` and `components`), verbatim, as
    /// `forms/<name>.json` in the folder holds it.
    pub modal: String,
    /// Who put the current modal: a person address, a place, or the bot
    /// itself. A re-put replaces it; `created_at` stays the first put.
    pub by: Option<String>,
    /// When this form was first created at runtime; a re-put keeps it
    /// (READONLY in the schema).
    pub created_at: Datetime,
    /// When the current modal was put; every put restates it.
    pub updated_at: Datetime,
}

impl Form {
    pub const TABLE: &'static str = "form";
}
