//! `edit`: exact text replacement, apples to apples with pots' rule.
//!
//! pots (`pi-durable/dist/tools/edit.js` and `edit-diff.js`) matches every `oldText`
//! against the same original content, refuses one that is not there, refuses one that is
//! there twice, refuses overlapping edits, and refuses a call that changes nothing — with
//! these exact sentences. That is what this does; what it does not do is pots' fuzzy
//! retry (normalized quotes, dashes, trailing space), so a match here is always exact.

use std::path::Path;

use serde_json::{Value, json};

use super::{Args, EventSender, Session, ToolError, schema};

/// What the model is told about `edit`.
pub fn definition() -> tsukuyomi_core::ToolDef {
    tsukuyomi_core::ToolDef::new(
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
pub async fn call(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let named = args.text("path")?;
    let path = session.resolve(named);
    let edits = args.array("edits")?;
    if edits.is_empty() {
        return Err(ToolError::protocol(
            "Edit tool input is invalid. edits must contain at least one replacement.",
        ));
    }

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
    let ending = detect_line_ending(content);
    let base = normalize_to_lf(content);

    let total = edits.len();
    let mut matched: Vec<Replacement> = Vec::with_capacity(total);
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
        let occurrences = base.matches(old_text.as_str()).count();
        if occurrences == 0 {
            return Err(ToolError::protocol(if total == 1 {
                format!(
                    "Could not find the exact text in {named}. The old text must match exactly including all whitespace and newlines."
                )
            } else {
                format!(
                    "Could not find edits[{index}] in {named}. The oldText must match exactly including all whitespace and newlines."
                )
            }));
        }
        if occurrences > 1 {
            return Err(ToolError::protocol(if total == 1 {
                format!(
                    "Found {occurrences} occurrences of the text in {named}. The text must be unique. Please provide more context to make it unique."
                )
            } else {
                format!(
                    "Found {occurrences} occurrences of edits[{index}] in {named}. Each oldText must be unique. Please provide more context to make it unique."
                )
            }));
        }
        let at = base.find(old_text.as_str()).expect("just counted");
        matched.push(Replacement {
            index,
            old_text,
            new_text,
            at,
        });
    }

    matched.sort_by_key(|edit| edit.at);
    for pair in matched.windows(2) {
        let (previous, current) = (&pair[0], &pair[1]);
        if previous.at + previous.old_text.len() > current.at {
            return Err(ToolError::protocol(format!(
                "edits[{}] and edits[{}] overlap in {named}. Merge them into one edit or target disjoint regions.",
                previous.index, current.index
            )));
        }
    }

    let mut edited = base.clone();
    for replacement in matched.iter().rev() {
        edited.replace_range(
            replacement.at..replacement.at + replacement.old_text.len(),
            &replacement.new_text,
        );
    }
    if edited == base {
        return Err(ToolError::protocol(if total == 1 {
            format!(
                "No changes made to {named}. The replacement produced identical content. This might indicate an issue with special characters or the text not existing as expected."
            )
        } else {
            format!("No changes made to {named}. The replacements produced identical content.")
        }));
    }

    let first_changed_line = first_changed_line(&base, &edited);
    let final_content = format!("{bom}{}", restore_line_endings(&edited, ending));
    tokio::fs::write(&path, final_content)
        .await
        .map_err(|error| unwritable(&path, error))?;

    Ok(json!({
        "output": format!("Successfully replaced {total} block(s) in {named}."),
        "path": named,
        "replacements": total,
        "firstChangedLine": first_changed_line,
    }))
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
