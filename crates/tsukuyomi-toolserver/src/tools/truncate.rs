//! Cutting tool output down to what a model can take, the way pots cuts it.
//!
//! Ported from pi-durable's `truncate.ts`, which is where pots' limits live: two
//! independent limits, whichever is hit first, and never a partial line — except the tail's
//! one rescue, when the last line alone is over the byte limit.

/// Lines a tool result keeps.
pub const DEFAULT_MAX_LINES: usize = 2000;

/// Bytes a tool result keeps.
pub const DEFAULT_MAX_BYTES: usize = 50 * 1024;

/// Characters of one `grep` match before it is cut.
pub const GREP_MAX_LINE_LENGTH: usize = 500;

/// What a cut kept and what it left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Truncation {
    /// The text to show.
    pub content: String,
    /// Whether anything was left out.
    pub truncated: bool,
    /// `lines` or `bytes`: what cut it.
    pub truncated_by: Option<&'static str>,
    /// Lines the whole text has.
    pub total_lines: usize,
    /// Bytes the whole text has.
    pub total_bytes: usize,
    /// Lines kept.
    pub output_lines: usize,
    /// Bytes kept.
    pub output_bytes: usize,
    /// The first line alone is over the byte limit, so nothing of it is shown here.
    pub first_line_exceeds_limit: bool,
    /// The tail's rescue: the kept text starts in the middle of a line.
    pub last_line_partial: bool,
}

/// Bytes of a string, as UTF-8.
pub fn byte_length(text: &str) -> usize {
    text.len()
}

/// A size the way pots writes one: `512B`, `1.5KB`, `2.0MB`.
pub fn format_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes}B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1}KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1}MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

/// The lines pots counts: split on `\n`, and a trailing newline adds no line, while empty
/// text adds none at all.
fn lines_for_counting(content: &str) -> Vec<&str> {
    if content.is_empty() {
        return Vec::new();
    }
    let mut lines: Vec<&str> = content.split('\n').collect();
    if content.ends_with('\n') {
        lines.pop();
    }
    lines
}

/// Keep the first lines that fit.
pub fn truncate_head(content: &str) -> Truncation {
    truncate_head_with(content, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES)
}

/// Keep the first lines that fit, under the limits given.
pub fn truncate_head_with(content: &str, max_lines: usize, max_bytes: usize) -> Truncation {
    let total_bytes = byte_length(content);
    let lines = lines_for_counting(content);
    let total_lines = lines.len();

    if total_lines <= max_lines && total_bytes <= max_bytes {
        return Truncation {
            content: content.to_string(),
            truncated: false,
            truncated_by: None,
            total_lines,
            total_bytes,
            output_lines: total_lines,
            output_bytes: total_bytes,
            first_line_exceeds_limit: false,
            last_line_partial: false,
        };
    }

    let first_line_bytes = byte_length(lines.first().copied().unwrap_or(""));
    if first_line_bytes > max_bytes {
        return Truncation {
            content: String::new(),
            truncated: true,
            truncated_by: Some("bytes"),
            total_lines,
            total_bytes,
            output_lines: 0,
            output_bytes: 0,
            first_line_exceeds_limit: true,
            last_line_partial: false,
        };
    }

    let mut kept: Vec<&str> = Vec::new();
    let mut kept_bytes = 0usize;
    let mut truncated_by = "lines";
    for (index, line) in lines.iter().enumerate().take(max_lines) {
        let line_bytes = byte_length(line) + usize::from(index > 0);
        if kept_bytes + line_bytes > max_bytes {
            truncated_by = "bytes";
            break;
        }
        kept.push(line);
        kept_bytes += line_bytes;
    }
    if kept.len() >= max_lines && kept_bytes <= max_bytes {
        truncated_by = "lines";
    }

    let output = kept.join("\n");
    Truncation {
        content: output.clone(),
        truncated: true,
        truncated_by: Some(truncated_by),
        total_lines,
        total_bytes,
        output_lines: kept.len(),
        output_bytes: byte_length(&output),
        first_line_exceeds_limit: false,
        last_line_partial: false,
    }
}

/// Keep the last lines that fit: what a command's output wants, since the end is what
/// says how it went.
pub fn truncate_tail(content: &str) -> Truncation {
    truncate_tail_with(content, DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES)
}

/// Keep the last lines that fit, under the limits given.
pub fn truncate_tail_with(content: &str, max_lines: usize, max_bytes: usize) -> Truncation {
    let total_bytes = byte_length(content);
    let lines = lines_for_counting(content);
    let total_lines = lines.len();

    if total_lines <= max_lines && total_bytes <= max_bytes {
        return Truncation {
            content: content.to_string(),
            truncated: false,
            truncated_by: None,
            total_lines,
            total_bytes,
            output_lines: total_lines,
            output_bytes: total_bytes,
            first_line_exceeds_limit: false,
            last_line_partial: false,
        };
    }

    let mut kept: Vec<String> = Vec::new();
    let mut kept_bytes = 0usize;
    let mut truncated_by = "lines";
    let mut last_line_partial = false;
    for line in lines.iter().rev() {
        if kept.len() >= max_lines {
            break;
        }
        let line_bytes = byte_length(line) + usize::from(!kept.is_empty());
        if kept_bytes + line_bytes > max_bytes {
            truncated_by = "bytes";
            // One enormous last line would otherwise leave nothing but the blank lines
            // after it, so its end is kept instead: the answer is in its tail.
            let separator = usize::from(!kept.is_empty());
            let remaining = max_bytes.saturating_sub(kept_bytes + separator);
            let nothing_but_blank_lines = kept.iter().all(|kept| kept.trim().is_empty());
            if (kept.is_empty() || (!line.trim().is_empty() && nothing_but_blank_lines))
                && remaining > 0
            {
                let tail = tail_of_line(line, remaining);
                kept_bytes += byte_length(&tail) + separator;
                kept.insert(0, tail);
                last_line_partial = true;
            }
            break;
        }
        kept.insert(0, (*line).to_string());
        kept_bytes += line_bytes;
    }
    if kept.len() >= max_lines && kept_bytes <= max_bytes {
        truncated_by = "lines";
    }

    let output = kept.join("\n");
    Truncation {
        content: output.clone(),
        truncated: true,
        truncated_by: Some(truncated_by),
        total_lines,
        total_bytes,
        output_lines: kept.len(),
        output_bytes: byte_length(&output),
        first_line_exceeds_limit: false,
        last_line_partial,
    }
}

/// The last `max_bytes` bytes of a line, starting on a character boundary.
fn tail_of_line(line: &str, max_bytes: usize) -> String {
    if line.len() <= max_bytes {
        return line.to_string();
    }
    let mut start = line.len() - max_bytes;
    while start < line.len() && !line.is_char_boundary(start) {
        start += 1;
    }
    line[start..].to_string()
}

/// Cut one line to `max_chars` characters, saying so: what `grep` prints for a long match.
pub fn truncate_line(line: &str) -> (String, bool) {
    let characters = line.chars().count();
    if characters <= GREP_MAX_LINE_LENGTH {
        return (line.to_string(), false);
    }
    let mut cut: String = line.chars().take(GREP_MAX_LINE_LENGTH).collect();
    cut.push_str("... [truncated]");
    (cut, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_trailing_newline_adds_no_line() {
        assert_eq!(lines_for_counting("a\nb\n"), vec!["a", "b"]);
        assert_eq!(lines_for_counting("a\nb"), vec!["a", "b"]);
        assert_eq!(lines_for_counting(""), Vec::<&str>::new());
    }

    #[test]
    fn a_short_text_is_not_cut() {
        let truncation = truncate_head("one\ntwo\n");
        assert!(!truncation.truncated);
        assert_eq!(truncation.content, "one\ntwo\n");
        assert_eq!(truncation.total_lines, 2);
    }

    #[test]
    fn the_head_keeps_lines_and_never_half_of_one() {
        let text = (1..=2500)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let truncation = truncate_head(&text);
        assert!(truncation.truncated);
        assert_eq!(truncation.truncated_by, Some("lines"));
        assert_eq!(truncation.output_lines, DEFAULT_MAX_LINES);
        assert!(truncation.content.ends_with("line 2000"));
    }

    #[test]
    fn a_first_line_over_the_limit_is_measured_not_shown() {
        let text = "x".repeat(DEFAULT_MAX_BYTES + 1);
        let truncation = truncate_head(&text);
        assert!(truncation.first_line_exceeds_limit);
        assert_eq!(truncation.content, "");
        assert_eq!(truncation.output_bytes, 0);
    }

    #[test]
    fn the_tail_keeps_the_end() {
        let text = (1..=2500)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let truncation = truncate_tail(&text);
        assert!(truncation.truncated);
        assert!(truncation.content.starts_with("line 501"));
        assert!(truncation.content.ends_with("line 2500"));
    }

    #[test]
    fn one_enormous_last_line_keeps_its_end() {
        let text = format!("first\n{}\n", "y".repeat(DEFAULT_MAX_BYTES * 2));
        let truncation = truncate_tail(&text);
        assert!(truncation.truncated);
        assert!(truncation.last_line_partial);
        assert_eq!(truncation.output_bytes, DEFAULT_MAX_BYTES);
    }

    #[test]
    fn sizes_read_like_pots() {
        assert_eq!(format_size(512), "512B");
        assert_eq!(format_size(1536), "1.5KB");
        assert_eq!(format_size(2 * 1024 * 1024), "2.0MB");
    }

    #[test]
    fn long_lines_are_cut_with_a_mark() {
        let (text, cut) = truncate_line(&"z".repeat(GREP_MAX_LINE_LENGTH + 1));
        assert!(cut);
        assert!(text.ends_with("... [truncated]"));
        assert_eq!(text.chars().count(), GREP_MAX_LINE_LENGTH + 15);
    }
}
