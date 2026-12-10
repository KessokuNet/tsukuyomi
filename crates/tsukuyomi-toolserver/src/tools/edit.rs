//! `edit`: exact text replacement, apples to apples with pots' rule.
//!
//! pots (`pi-durable/dist/tools/edit.js` and `edit-diff.js`) matches every `oldText`
//! against the same original content, refuses one that is not there, refuses one that is
//! there twice, refuses overlapping edits, and refuses a call that changes nothing — with
//! these exact sentences. That is what this does; what it does not do is pots' fuzzy
//! retry (normalized quotes, dashes, trailing space), so a match here is always exact.

use std::path::Path;

use serde_json::{Value, json};
use tsukuyomi_core::ToolDef;

use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// What the model is told about `edit`.
fn definition() -> ToolDef {
    ToolDef::new(
        "edit",
        "Edit a single file using exact text replacement. Every edits[].oldText must match a unique, \
         non-overlapping region of the original file. If two changes affect the same block or nearby \
         lines, merge them into one edit instead of emitting overlapping edits. Do not include large \
         unchanged regions just to connect distant changes.",
        schema(
            json!({
                "path": {"type": "string", "description": "Path to the file to edit (relative or absolute)"},
                "edits": {
                    "type": "array",
                    "description": "One or more targeted replacements. Each edit is matched against the original file, not incrementally. Do not include overlapping or nested edits. If two changes touch the same block or nearby lines, merge them into one edit instead.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "oldText": {"type": "string", "description": "Exact text for one targeted replacement. It must be unique in the original file and must not overlap with any other edits[].oldText in the same call."},
                            "newText": {"type": "string", "description": "Replacement text for this targeted edit."},
                        },
                        "required": ["oldText", "newText"],
                        "additionalProperties": true,
                    },
                },
            }),
            &["path", "edits"],
        ),
    )
}

/// One replacement, as the call gave it.
struct Replacement {
    index: usize,
    old_text: String,
    new_text: String,
    at: usize,
}

/// Edit a file.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let named = args.text("path")?;
    let edits = args.array("edits")?;
    let total = edits.len();
    if total == 0 {
        return Err(ToolError::protocol(
            "Edit tool input is invalid. edits must contain at least one replacement.",
        ));
    }

    let document = Document::read(session, named).await?;
    let replacements = plan(&document.base, edits, named)?;
    check_overlaps(&replacements, named)?;
    let edited = splice(&document.base, &replacements);
    if edited == document.base {
        return Err(unchanged(named, total));
    }

    let first_changed_line = first_changed_line(&document.base, &edited);
    document.write(&edited).await?;
    Ok(report(named, total, first_changed_line))
}

/// The file an edit works on: how it was named, what it holds, and the two things that must
/// survive a round trip without the model ever seeing them — its byte order mark and its
/// line ending.
struct Document {
    path: std::path::PathBuf,
    bom: &'static str,
    ending: &'static str,
    base: String,
}

impl Document {
    /// Read the file `named`, as the session resolves it.
    async fn read(session: &Session, named: &str) -> Result<Self, ToolError> {
        let path = session.resolve(named);
        let bytes = tokio::fs::read(&path).await.map_err(|error| {
            let code = match error.kind() {
                std::io::ErrorKind::NotFound => "not_found",
                std::io::ErrorKind::PermissionDenied => "permission",
                _ => "io",
            };
            ToolError::file_at(
                code,
                &path,
                format!("Could not edit file: {named}. Error code: {code}."),
            )
        })?;
        let raw = String::from_utf8_lossy(&bytes).to_string();
        let (bom, content) = strip_bom(&raw);
        // `strip_bom` only ever answers "" or the mark itself, so this is the same value
        // without borrowing the file's text.
        let bom = if bom.is_empty() { "" } else { "\u{feff}" };
        let ending = detect_line_ending(content);
        Ok(Self {
            path,
            bom,
            ending,
            base: normalize_to_lf(content),
        })
    }

    /// Write `edited` back, with the file's own line ending and byte order mark restored.
    async fn write(&self, edited: &str) -> Result<(), ToolError> {
        let content = format!("{}{}", self.bom, restore_line_endings(edited, self.ending));
        tokio::fs::write(&self.path, content)
            .await
            .map_err(|error| unwritable(&self.path, error))
    }
}

/// Every edit placed in the original, sorted by where it starts.
///
/// Each `oldText` is matched against the original file, never incrementally, so two edits
/// that touch the same region are detectable rather than silently applied in turn.
fn plan(base: &str, edits: &[Value], named: &str) -> Result<Vec<Replacement>, ToolError> {
    let total = edits.len();
    let mut planned: Vec<Replacement> = Vec::with_capacity(total);
    for (index, edit) in edits.iter().enumerate() {
        let edit = Args::new(edit);
        let old_text = normalize_to_lf(edit.text("oldText")?);
        let new_text = normalize_to_lf(edit.text("newText")?);
        if old_text.is_empty() {
            return Err(ToolError::protocol(if total == 1 {
                format!("oldText must not be empty in {named}.")
            } else {
                format!("edits[{index}].oldText must not be empty in {named}.")
            }));
        }
        let at = locate(base, &old_text, index, total, named)?;
        planned.push(Replacement {
            index,
            old_text,
            new_text,
            at,
        });
    }
    planned.sort_by_key(|edit| edit.at);
    Ok(planned)
}

/// Where `old_text` sits in `base`, when it sits in exactly one place.
fn locate(
    base: &str,
    old_text: &str,
    index: usize,
    total: usize,
    named: &str,
) -> Result<usize, ToolError> {
    let occurrences = base.matches(old_text).count();
    match occurrences {
        0 => Err(ToolError::protocol(if total == 1 {
            format!(
                "Could not find the exact text in {named}. The old text must match exactly including all whitespace and newlines."
            )
        } else {
            format!(
                "Could not find edits[{index}] in {named}. The oldText must match exactly including all whitespace and newlines."
            )
        })),
        1 => Ok(base.find(old_text).expect("just counted one")),
        _ => Err(ToolError::protocol(if total == 1 {
            format!(
                "Found {occurrences} occurrences of the text in {named}. The text must be unique. Please provide more context to make it unique."
            )
        } else {
            format!(
                "Found {occurrences} occurrences of edits[{index}] in {named}. Each oldText must be unique. Please provide more context to make it unique."
            )
        })),
    }
}

/// Refuse edits whose regions intersect.
fn check_overlaps(replacements: &[Replacement], named: &str) -> Result<(), ToolError> {
    for pair in replacements.windows(2) {
        let (previous, current) = (&pair[0], &pair[1]);
        if previous.at + previous.old_text.len() > current.at {
            return Err(ToolError::protocol(format!(
                "edits[{}] and edits[{}] overlap in {named}. Merge them into one edit or target disjoint regions.",
                previous.index, current.index
            )));
        }
    }
    Ok(())
}

/// The file with every replacement made, from the end backwards so earlier offsets stay
/// valid.
fn splice(base: &str, replacements: &[Replacement]) -> String {
    let mut edited = base.to_string();
    for replacement in replacements.iter().rev() {
        edited.replace_range(
            replacement.at..replacement.at + replacement.old_text.len(),
            &replacement.new_text,
        );
    }
    edited
}

/// A call that would change nothing is a mistake, not a success.
fn unchanged(named: &str, total: usize) -> ToolError {
    ToolError::protocol(if total == 1 {
        format!(
            "No changes made to {named}. The replacement produced identical content. This might indicate an issue with special characters or the text not existing as expected."
        )
    } else {
        format!("No changes made to {named}. The replacements produced identical content.")
    })
}

/// What a successful edit answers.
fn report(named: &str, total: usize, first_changed_line: usize) -> Value {
    json!({
        "output": format!("Successfully replaced {total} block(s) in {named}."),
        "path": named,
        "replacements": total,
        "firstChangedLine": first_changed_line,
    })
}

fn unwritable(path: &Path, error: std::io::Error) -> ToolError {
    let code = match error.kind() {
        std::io::ErrorKind::PermissionDenied => "permission",
        _ => "io",
    };
    ToolError::file_at(code, path, format!("{}: {error}", path.display()))
}

/// A byte order mark, which the model cannot see and so cannot put in an `oldText`.
fn strip_bom(text: &str) -> (&str, &str) {
    match text.strip_prefix('\u{feff}') {
        Some(rest) => ("\u{feff}", rest),
        None => ("", text),
    }
}

/// The line ending a file already uses, so untouched lines keep it.
fn detect_line_ending(text: &str) -> &'static str {
    match (text.find("\r\n"), text.find('\n')) {
        (Some(crlf), Some(lf)) if crlf < lf => "\r\n",
        _ => "\n",
    }
}

fn normalize_to_lf(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

fn restore_line_endings(text: &str, ending: &str) -> String {
    if ending == "\r\n" {
        text.replace('\n', "\r\n")
    } else {
        text.to_string()
    }
}

/// The first line that differs, from 1: what a viewer scrolls to.
fn first_changed_line(before: &str, after: &str) -> usize {
    let before: Vec<&str> = before.split('\n').collect();
    let after: Vec<&str> = after.split('\n').collect();
    let index = before
        .iter()
        .zip(after.iter())
        .position(|(old, new)| old != new)
        .unwrap_or(before.len().min(after.len()));
    index + 1
}

/// `edit`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Edit;

impl Tool for Edit {
    fn definition(&self) -> ToolDef {
        definition()
    }

    fn call<'a>(
        &'a self,
        session: &'a Session,
        arguments: &'a Value,
        events: Option<&'a EventSender>,
    ) -> RunFuture<'a> {
        Box::pin(run(session, arguments, events))
    }
}

#[cfg(test)]
mod tests {
    use super::{detect_line_ending, first_changed_line, normalize_to_lf, strip_bom};

    #[test]
    fn a_bom_is_kept_out_of_the_match_and_put_back() {
        let (bom, text) = strip_bom("\u{feff}hello\n");
        assert_eq!(bom, "\u{feff}");
        assert_eq!(text, "hello\n");
    }

    #[test]
    fn crlf_is_detected_and_normalized() {
        assert_eq!(detect_line_ending("a\r\nb\r\n"), "\r\n");
        assert_eq!(detect_line_ending("a\nb\n"), "\n");
        assert_eq!(normalize_to_lf("a\r\nb\r"), "a\nb\n");
    }

    #[test]
    fn the_first_changed_line_is_counted_from_one() {
        assert_eq!(first_changed_line("a\nb\nc\n", "a\nB\nc\n"), 2);
        assert_eq!(first_changed_line("a\n", "a\nb\n"), 2);
    }
}
