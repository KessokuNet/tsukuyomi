//! The `form` tool: forms created at runtime, kept in the database.
//!
//! A `WakeTools`-shaped wrapper: its own `form` name is intercepted and
//! everything else delegates to the host under it. The rows are the store's
//! ([`Forms`], 0030); Discord opens a stored form through its `FormSource`
//! seam, ahead of the shipped folder file of the same name, so a form put
//! here is what a `form:<name>` button opens from the next click on — and
//! deleting it hands the name back to the file.
//!
//! Validation lives here, at write time: the name must be one a
//! `form:<name>` button can name (letters, digits, `-` and `_`, as
//! Discord's `form_name` rules it) and the modal must be a modal's data
//! (a `title` string and a `components` array), refused as a tool error
//! the model can correct rather than discovered at click time. The store
//! itself keeps the modal as JSON text and knows nothing of modals.
//!
//! Provenance: this host is handed no place or person — a tool call carries
//! neither — so `by` is the caller's word, defaulting to `bot`, exactly as
//! the artifact put stamps its own (`memory.rs`: an optional `by`, else
//! the bot). The stored `created_at` is the first put's; a re-put replaces
//! the modal and `by`.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};
use tsukuyomi_store::Forms;

/// The `form` tool, beside every tool `tools` serves.
pub struct FormTools {
    forms: Forms,
    tools: Arc<dyn ToolHost>,
}

impl FormTools {
    /// The form tool over `forms`, beside `tools`.
    pub fn new(forms: Forms, tools: Arc<dyn ToolHost>) -> Self {
        Self { forms, tools }
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["form"];

    /// The form tool, as the model sees it.
    fn definition() -> ToolDef {
        ToolDef::new(
            "form",
            "Create, read, list or delete a runtime form: the modal a `form:<name>` Discord \
             button opens. A stored form overrides a shipped `forms/<name>.json` in the bot \
             folder of the same name (deleting it makes the file apply again), and a stored \
             form works with no folder at all. action is put, get, list or delete. put takes \
             name (letters, digits, - and _) and modal: Discord's modal data, a `title` \
             string and a `components` array — for example \
             {\"title\":\"Report a bug\",\"components\":[{\"type\":1,\"components\":[{\"type\":4,\"custom_id\":\"summary\",\"label\":\"What broke?\",\"style\":2}]}]}. \
             Putting a name that is stored already edits it. by (optional, default bot) is \
             who is putting it. get takes name and answers with the stored modal and its \
             provenance; list answers every stored form's name; delete takes name. Returns \
             what was stored, or the refusal a bad name or modal earns.",
            json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["put", "get", "list", "delete"] },
                    "name": { "type": "string" },
                    "modal": { "type": ["object", "string"] },
                    "by": { "type": "string" }
                },
                "required": ["action"]
            }),
        )
    }

    /// `form`: put, get, list or delete a stored form.
    async fn form(&self, arguments: &Value) -> Result<Value> {
        match text(arguments, "action")? {
            "put" => {
                let name = name(arguments)?;
                let modal = modal(arguments)?;
                let by = optional(arguments, "by").unwrap_or("bot");
                let kept = self.forms.put(name, &modal.to_string(), Some(by)).await?;
                Ok(Value::String(format!(
                    "form `{}` stored (by {}); a `form:{}` button now opens it, overriding any forms/{}.json in the folder.",
                    kept.name, by, kept.name, kept.name
                )))
            }
            "get" => {
                let name = name(arguments)?;
                let Some(form) = self.forms.get(name).await? else {
                    return Err(Error::Tool(format!(
                        "there is no stored form named `{name}`; list shows what is stored"
                    )));
                };
                let modal: Value = serde_json::from_str(&form.modal)
                    .unwrap_or_else(|_| Value::String(form.modal.clone()));
                Ok(json!({
                    "name": form.name,
                    "modal": modal,
                    "by": form.by,
                    "created_at": form.created_at.to_string(),
                    "updated_at": form.updated_at.to_string()
                }))
            }
            "list" => {
                let forms = self.forms.list().await?;
                if forms.is_empty() {
                    return Ok(Value::String(
                        "No stored forms. A `form:<name>` button opens the folder's forms/<name>.json when there is one."
                            .to_string(),
                    ));
                }
                let lines: Vec<String> = forms
                    .iter()
                    .map(|form| {
                        format!(
                            "{} (by {}, updated {})",
                            form.name,
                            form.by.as_deref().unwrap_or("?"),
                            form.updated_at
                        )
                    })
                    .collect();
                Ok(Value::String(format!(
                    "Stored forms (a stored form overrides the folder file of the same name):\n{}",
                    lines.join("\n")
                )))
            }
            "delete" => {
                let name = name(arguments)?;
                let Some(form) = self.forms.delete(name).await? else {
                    return Err(Error::Tool(format!(
                        "there is no stored form named `{name}`; list shows what is stored"
                    )));
                };
                Ok(Value::String(format!(
                    "deleted the stored form `{}`; a folder file forms/{}.json, if there is one, applies again.",
                    form.name, form.name
                )))
            }
            other => Err(Error::Tool(format!(
                "`action` is put, get, list or delete, not `{other}`"
            ))),
        }
    }
}

#[async_trait]
impl ToolHost for FormTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.tools.definitions().await?;
        definitions.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        definitions.push(FormTools::definition());
        Ok(definitions)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        match name {
            "form" => self.form(arguments).await,
            other => self.tools.execute(other, arguments).await,
        }
    }
}

/// `name` from `arguments`, validated as a `form:<name>` button's name:
/// letters, digits, `-` and `_` (Discord's `form_name` rule, applied to
/// the bare name a tool is handed rather than a click's custom id).
fn name(arguments: &Value) -> Result<&str> {
    let name = text(arguments, "name")?;
    let fine = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    if !name.bytes().all(fine) {
        return Err(Error::Tool(format!(
            "`{name}` is not a form name: letters, digits, - and _ only, as a `form:<name>` button names it"
        )));
    }
    Ok(name)
}

/// The `modal` from `arguments` — an object, or JSON text of one — shaped
/// as a modal's data, or why it is not: a `title` string and a `components`
/// array, the shape Discord's opener requires. Refused here, at put time,
/// so a click never discovers it.
fn modal(arguments: &Value) -> Result<Value> {
    let raw = arguments.get("modal").ok_or_else(|| {
        Error::Tool("`put` needs `modal`: a `title` string and a `components` array".to_string())
    })?;
    let modal: Value = match raw {
        Value::String(text) => serde_json::from_str(text)
            .map_err(|error| Error::Tool(format!("`modal` is not JSON: {error}")))?,
        other => other.clone(),
    };
    let shaped = modal.get("title").is_some_and(Value::is_string)
        && modal.get("components").is_some_and(Value::is_array);
    if !shaped {
        return Err(Error::Tool(
            "`modal` is not a Discord modal's data: a `title` string and a `components` array are required"
                .to_string(),
        ));
    }
    Ok(modal)
}

/// `name` from `arguments`, or why it is missing.
fn text<'a>(arguments: &'a Value, name: &str) -> Result<&'a str> {
    arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| Error::Tool(format!("{name} is required")))
}

/// An optional string argument: present and non-blank, or `None`.
fn optional<'a>(arguments: &'a Value, name: &str) -> Option<&'a str> {
    arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_put_refuses_garbage_before_it_is_stored() {
        // The breakage this pins: a modal that is not a modal's data,
        // stored, would only fail when a person clicked its button — in
        // front of them, as a wake the bot then has to explain.
        for wrong in [
            json!({ "modal": { "components": [] } }),
            json!({ "modal": { "title": "t", "components": {} } }),
            json!({ "modal": { "title": 1, "components": [] } }),
            json!({ "modal": "not json" }),
            json!({}),
        ] {
            assert!(modal(&wrong).is_err(), "{wrong}");
        }
        let right = json!({ "modal": { "title": "t", "components": [] } });
        assert!(modal(&right).is_ok(), "{right}");
        for wrong in ["../secrets", "a/b", "a b"] {
            assert!(name(&json!({ "name": wrong })).is_err(), "{wrong}");
        }
        assert_eq!(name(&json!({ "name": "bug-1" })).unwrap(), "bug-1");
    }
}
