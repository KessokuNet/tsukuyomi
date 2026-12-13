//! Runtime-created forms, as rows (database/schema/0030_forms.surql).
//!
//! A form is the modal a `form:<name>` button opens. The shipped forms are
//! files — `<folder>/forms/<name>.json` — and stay the fallback; a row here
//! overrides the file of the same name, so a form created or edited at
//! runtime wins and deleting the row hands the name back to the file. Which
//! of the two a click opens is the platform's resolution (see
//! `tsukuyomi`'s Discord platform, over its `FormSource` seam); this module
//! is only the rows.
//!
//! * **One row per name.** The record key is the name (and `name` is unique
//!   in the schema), so [`Forms::put`] is an upsert: a re-put edits the one
//!   row — the new modal, the new `by`, a restated `updated_at` — while
//!   `created_at` stays the first put's, being READONLY in the schema. That
//!   is the deliberate difference from artifacts, where the first writer's
//!   record stands because the same bytes are the same artifact: here a
//!   re-put is an edit, so the current modal's provenance is the latest
//!   putter's and the first put's time is what survives.
//! * **The modal is text, verbatim.** As the folder file holds it, so a row
//!   and its file are the same document for the reader that opens it. That
//!   the text is a modal's data is the caller's validation (the `form` tool
//!   refuses a bad shape before storing); the store keeps text and knows
//!   nothing of modals.
//!
//! Provenance: `by` is who put the current modal — a person address, a
//! place, or the bot itself, as the caller stamps it.

use surrealdb::engine::any::Any;
use surrealdb::types::RecordId;
use surrealdb::Surreal;
use tsukuyomi_core::{Error, Result};

use crate::model::Form;
use crate::typed::TypedStore;

/// The runtime-created forms over one typed connection, as `Artifacts` is
/// over its own.
#[derive(Debug, Clone)]
pub struct Forms {
    store: TypedStore<Any>,
}

impl Forms {
    /// The stored forms in `db`'s database.
    pub fn new(db: Surreal<Any>) -> Self {
        Self {
            store: TypedStore::new(db),
        }
    }

    /// Keep `modal` (JSON text) under `name`, replacing any modal already
    /// stored there: one row per name, its `created_at` the first put's and
    /// its `updated_at` and `by` this put's. `by` is who put it; `None`
    /// leaves the stored provenance (or none, on a first put).
    pub async fn put(&self, name: &str, modal: &str, by: Option<&str>) -> Result<Form> {
        let name = name_of(name)?;
        let mut response = self
            .store
            .client()
            .query(
                "UPSERT type::record('form', $name) SET \
                     name = $name, modal = $modal, \
                     by = $by ?? by, updated_at = time::now() \
                 RETURN AFTER;",
            )
            .bind(("name", name))
            .bind(("modal", modal.to_string()))
            .bind(("by", given(by)))
            .await
            .map_err(store_err("keeping the form"))?;
        response = response.check().map_err(store_err("keeping the form"))?;
        let rows: Vec<Form> = response.take(0).map_err(store_err("keeping the form"))?;
        rows.into_iter()
            .next()
            .ok_or_else(|| Error::Store("the database kept the form but said nothing".into()))
    }

    /// The stored form `name`, or `None` when there is none — the caller's
    /// cue to fall back to the folder file of the same name.
    pub async fn get(&self, name: &str) -> Result<Option<Form>> {
        let name = name_of(name)?;
        self.store
            .select::<Form>(RecordId::new(Form::TABLE, name))
            .await
    }

    /// Every stored form, by name. Rows only: no folder file is consulted
    /// here, so this lists what the database would open, not what the
    /// folder also holds.
    pub async fn list(&self) -> Result<Vec<Form>> {
        let mut response = self
            .store
            .client()
            .query("SELECT * FROM form ORDER BY name;")
            .await
            .map_err(store_err("listing the forms"))?;
        response = response.check().map_err(store_err("listing the forms"))?;
        response.take(0).map_err(store_err("listing the forms"))
    }

    /// Remove the stored form `name`, handing the name back to any folder
    /// file of the same name. `None` when there was no stored form.
    pub async fn delete(&self, name: &str) -> Result<Option<Form>> {
        let name = name_of(name)?;
        let record = RecordId::new(Form::TABLE, name);
        if self.store.select::<Form>(record.clone()).await?.is_none() {
            return Ok(None);
        }
        let mut response = self
            .store
            .client()
            .query("DELETE $rec RETURN BEFORE;")
            .bind(("rec", record))
            .await
            .map_err(store_err("removing the form"))?;
        response = response.check().map_err(store_err("removing the form"))?;
        let rows: Vec<Form> = response.take(0).map_err(store_err("removing the form"))?;
        Ok(rows.into_iter().next())
    }
}

fn store_err(what: &'static str) -> impl Fn(surrealdb::Error) -> Error {
    move |error| Error::Store(format!("{what}: {error}"))
}

/// A form name as a button spells it — letters, digits, `-` and `_`, the
/// rule Discord's `form_name` applies to a `form:<name>` custom id — or a
/// refusal saying what one is. The name is the record key, so a name
/// outside the rule is refused here as well as at every caller: it could
/// never be named by a button, and a key beyond the rule is a row nothing
/// can open.
fn name_of(name: &str) -> Result<String> {
    let fine = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    if !name.is_empty() && name.bytes().all(fine) {
        Ok(name.to_string())
    } else {
        Err(Error::Tool(format!(
            "`{name}` is not a form name: letters, digits, - and _ only, as a `form:<name>` button names it"
        )))
    }
}

/// A given string argument, trimmed, or `None` when it was absent or blank
/// (artifacts' reading of its own fields).
fn given(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

