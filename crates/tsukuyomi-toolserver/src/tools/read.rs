//! `read`: a file's text, or an image, the way pots reads one.
//!
//! pots' own `read` (`pi-durable/dist/tools/read.js`) is the reference: `path`, `offset`
//! from 1, `limit` lines, the head truncated to 2000 lines or 50 KB, and a notice that
//! says where to continue. The answer is the text as a JSON string — pots'
//! `structuredOutput` for this tool — or, for an image, `{type, data, mimeType}` so a
//! caller with an image in hand can show it.

use std::path::Path;

use base64::Engine;
use serde_json::{Value, json};
use tsukuyomi_core::ToolDef;

use super::truncate::{DEFAULT_MAX_BYTES, format_size, truncate_head};
use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// What the model is told about `read`.
fn definition() -> ToolDef {
    tsukuyomi_core::ToolDef::new(
        "read",
        format!(
            "Read the contents of a file. Supports text files and images (jpg, png, gif, webp, bmp). \
             Images are sent as attachments. For text files, output is truncated to {} lines or {}KB \
             (whichever is hit first). Use offset/limit for large files. When you need the full file, \
             continue with offset until complete.",
            super::truncate::DEFAULT_MAX_LINES,
            DEFAULT_MAX_BYTES / 1024
        ),
        schema(
            json!({
                "path": {"type": "string", "description": "Path to the file to read (relative or absolute)"},
                "offset": {"type": "number", "description": "Line number to start reading from (1-indexed)"},
                "limit": {"type": "number", "description": "Maximum number of lines to read"},
            }),
            &["path"],
        ),
    )
}

/// The image types pots sends, by extension.
fn image_mime(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    match extension.as_str() {
        "jpg" | "jpeg" => Some("image/jpeg"),
        "png" => Some("image/png"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "bmp" => Some("image/bmp"),
        _ => None,
    }
}

/// Read a file.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let named = args.text("path")?;
    let path = session.resolve(named);
    let offset = args.optional_number("offset")?;
    let limit = args.optional_number("limit")?;

    if let Some(mime_type) = image_mime(&path) {
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|error| unreadable(&path, error))?;
        let data = base64::engine::general_purpose::STANDARD.encode(bytes);
        return Ok(json!({"type": "image", "data": data, "mimeType": mime_type}));
    }

    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|error| unreadable(&path, error))?;
    let raw = String::from_utf8_lossy(&bytes);
    // pots' reader decodes with the BOM skipped, so a file pots considers plain text does
    // not start with an invisible character here either.
    let text = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    Ok(Value::String(text_of(text, named, offset, limit)?))
}

fn unreadable(path: &Path, error: std::io::Error) -> ToolError {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => "not_found",
        std::io::ErrorKind::PermissionDenied => "permission",
        _ => "io",
    };
    if error.kind() == std::io::ErrorKind::InvalidData {
        return ToolError::file_at("not_text", path, format!("{} is not text", path.display()));
    }
    ToolError::file_at(code, path, format!("{}: {error}", path.display()))
}

/// The selected lines, cut to what a model can take, with pots' notices.
fn text_of(
    text: &str,
    named: &str,
    offset: Option<f64>,
    limit: Option<f64>,
) -> Result<String, ToolError> {
    let mut lines: Vec<&str> = text.split('\n').collect();
    if text.ends_with('\n') || text.is_empty() {
        lines.pop();
    }
    let total_file_lines = lines.len();

    // pots converts an offset of 1 to line 0 and ignores anything below 1; `limit` is a
    // count of lines from there, and pots truncates a fractional one toward zero.
    let start_line = offset.map_or(0, |offset| (offset as i64).max(1) as usize - 1);
    if start_line >= total_file_lines && total_file_lines > 0 {
        return Err(ToolError::file(
            "out_of_range",
            format!(
                "Offset {} is beyond end of file ({total_file_lines} lines total)",
                offset.unwrap_or(1.0)
            ),
        ));
    }
    let start_line_display = start_line + 1;
    let user_limited_lines = limit.map(|limit| {
        let limit = limit.max(0.0) as usize;
        limit.min(total_file_lines.saturating_sub(start_line))
    });
    let end_line = user_limited_lines.map_or(total_file_lines, |count| start_line + count);
    let selected = lines
        .get(start_line..end_line.min(total_file_lines))
        .unwrap_or(&[])
        .join("\n");

    let truncation = truncate_head(&selected);
    if truncation.first_line_exceeds_limit {
        return Ok(format!(
            "[Line {start_line_display} is {}, exceeds the {} limit. Use bash: sed -n '{}p' {} | head -c {}]",
            format_size(truncation.total_bytes.max(1)),
            format_size(DEFAULT_MAX_BYTES),
            start_line_display,
            named,
            DEFAULT_MAX_BYTES
        ));
    }
    let mut output = truncation.content.clone();
    if truncation.truncated {
        let end_line_display = start_line_display + truncation.output_lines.saturating_sub(1);
        let next_offset = end_line_display + 1;
        let limit_text = if truncation.truncated_by == Some("bytes") {
            format!(" ({} limit)", format_size(DEFAULT_MAX_BYTES))
        } else {
            String::new()
        };
        output.push_str(&format!(
            "\n\n[Showing lines {start_line_display}-{end_line_display} of {total_file_lines}{limit_text}. Use offset={next_offset} to continue.]"
        ));
    } else if let Some(count) = user_limited_lines
        && start_line + count < total_file_lines
    {
        let remaining = total_file_lines - (start_line + count);
        output.push_str(&format!(
            "\n\n[{remaining} more lines in file. Use offset={} to continue.]",
            start_line + count + 1
        ));
    }
    Ok(output)
}

/// `read`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Read;

impl Tool for Read {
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
    use super::text_of;

    #[test]
    fn a_whole_file_comes_back_as_it_is() {
        assert_eq!(
            text_of("one\ntwo\n", "f", None, None).expect("a read"),
            "one\ntwo"
        );
        assert_eq!(
            text_of("one\ntwo", "f", None, None).expect("a read"),
            "one\ntwo"
        );
    }

    #[test]
    fn an_offset_counts_from_one() {
        assert_eq!(
            text_of("a\nb\nc\n", "f", Some(2.0), None).expect("a read"),
            "b\nc"
        );
    }

    #[test]
    fn a_limit_says_where_to_continue() {
        let text = text_of("a\nb\nc\nd\n", "f", Some(1.0), Some(2.0)).expect("a read");
        assert_eq!(
            text,
            "a\nb\n\n[2 more lines in file. Use offset=3 to continue.]"
        );
    }

    #[test]
    fn an_offset_past_the_end_says_so() {
        let error = text_of("a\n", "f", Some(9.0), None).expect_err("past the end");
        assert_eq!(
            error.message,
            "Offset 9 is beyond end of file (1 lines total)"
        );
    }
}
