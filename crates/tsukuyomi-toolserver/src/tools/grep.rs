//! `grep`: ripgrep's JSON, read the way pots reads it.
//!
//! shells out to `rg` (`pi-coding-agent/dist/core/tools/grep.js`) and this is that
//! loop: the same flags, the same `path:line: text` lines, the same match limit, context
//! window, byte cap and notices. Reimplementing the search in Rust would have been a
//! different tool with a different idea of what a match is; using the same program keeps
//! the answer the same.

use std::path::{Path, PathBuf};

use base64::Engine;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tsukuyomi_core::ToolDef;

use super::truncate::{
    DEFAULT_MAX_BYTES, GREP_MAX_LINE_LENGTH, format_size, truncate_head_with, truncate_line,
};
use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// Matches a search returns unless the call says otherwise.
const DEFAULT_LIMIT: usize = 100;

/// What the model is told about `grep`.
fn definition() -> ToolDef {
    ToolDef::new(
        "grep",
        format!(
            "Search file contents for a pattern. Returns matching lines with file paths and line \
             numbers. Respects .gitignore. Output is truncated to {DEFAULT_LIMIT} matches or {}KB \
             (whichever is hit first). Long lines are truncated to {GREP_MAX_LINE_LENGTH} chars.",
            DEFAULT_MAX_BYTES / 1024
        ),
        schema(
            json!({
                "pattern": {"type": "string", "description": "Search pattern (regex or literal string)"},
                "path": {"type": "string", "description": "Directory or file to search (default: current directory)"},
                "glob": {"type": "string", "description": "Filter files by glob pattern relative to path, e.g. 'src/**/*.ts'. Without '/', e.g. '*.ts', it matches file names at any depth"},
                "ignoreCase": {"type": "boolean", "description": "Case-insensitive search (default: false)"},
                "literal": {"type": "boolean", "description": "Treat pattern as literal string instead of regex (default: false)"},
                "context": {"type": "number", "description": "Number of lines to show before and after each match (default: 0)"},
                "limit": {"type": "number", "description": "Maximum number of matches to return (default: 100)"},
            }),
            &["pattern"],
        ),
    )
}

/// Search a directory or a file.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let request = Request::parse(arguments)?;
    let search_path = session.resolve(request.named);
    let is_directory = is_directory(&search_path).await?;

    let mut child = spawn_rg(&search_path, is_directory, &request)?;
    let stderr = drain(child.stderr.take().expect("rg is spawned with a stderr"));
    let mut search = Search::new(request.limit, request.context, is_directory, &search_path);
    let stopped_at_limit = scan(&mut child, &mut search).await?;
    let status = child
        .wait()
        .await
        .map_err(|error| ToolError::execution("io", format!("waiting for ripgrep: {error}")))?;
    // Never dropped: a full pipe buffer would block rg, and then `wait` would never return.
    let stderr = stderr.await.unwrap_or_default();
    check_status(stopped_at_limit, status, &stderr)?;
    Ok(Value::String(search.finish()))
}

/// A `grep` call, as its arguments spell it.
struct Request<'a> {
    pattern: &'a str,
    named: &'a str,
    glob: Option<&'a str>,
    ignore_case: bool,
    literal: bool,
    context: usize,
    limit: usize,
}

impl<'a> Request<'a> {
    fn parse(arguments: &'a Value) -> Result<Self, ToolError> {
        let args = Args::new(arguments);
        Ok(Self {
            pattern: args.text("pattern")?,
            named: args.optional_text("path")?.unwrap_or("."),
            glob: args.optional_text("glob")?,
            ignore_case: args.optional_bool("ignoreCase")?,
            literal: args.optional_bool("literal")?,
            context: args
                .optional_number("context")?
                .map(|context| if context > 0.0 { context as usize } else { 0 })
                .unwrap_or(0),
            limit: args
                .optional_number("limit")?
                .map(|limit| (limit as i64).max(1) as usize)
                .unwrap_or(DEFAULT_LIMIT),
        })
    }
}

/// Whether the path is a directory, as a search needs to know: a file is passed to rg as
/// the file, a directory as rg's working directory.
async fn is_directory(search_path: &Path) -> Result<bool, ToolError> {
    tokio::fs::metadata(search_path)
        .await
        .map(|metadata| metadata.is_dir())
        .map_err(|_| {
            ToolError::file_at(
                "not_found",
                search_path,
                format!("Path not found: {}", search_path.display()),
            )
        })
}

/// Keep reading rg's stderr so it never fills, and answer with what it said.
fn drain(stderr: tokio::process::ChildStderr) -> tokio::task::JoinHandle<String> {
    tokio::spawn(async move {
        let mut text = String::new();
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            text.push_str(&line);
            text.push('\n');
        }
        text
    })
}

/// What one line of `rg --json` says, when it says anything this tool wants.
struct Hit {
    file: String,
    line: usize,
    text: String,
    is_match: bool,
}

impl Hit {
    /// The hit a line carries, or `None` for every other event rg emits (`begin`, `end`,
    /// `summary`) and for a line that is not JSON at all.
    fn parse(line: &str) -> Option<Self> {
        if line.trim().is_empty() {
            return None;
        }
        let event: Value = serde_json::from_str(line).ok()?;
        let is_match = event["type"] == "match";
        if !is_match && event["type"] != "context" {
            return None;
        }
        Some(Self {
            file: decode_text(&event["data"]["path"])?,
            line: event["data"]["line_number"].as_u64()? as usize,
            text: decode_text(&event["data"]["lines"]).unwrap_or_default(),
            is_match,
        })
    }
}

/// Read rg's output into `search` until it has what it needs, and say whether the limit is
/// what stopped it.
async fn scan(child: &mut Child, search: &mut Search) -> Result<bool, ToolError> {
    let stdout = child.stdout.take().expect("rg is spawned with a stdout");
    let mut reader = BufReader::new(stdout).lines();
    while let Some(line) = reader
        .next_line()
        .await
        .map_err(|error| ToolError::execution("io", format!("reading ripgrep's output: {error}")))?
    {
        let Some(hit) = Hit::parse(&line) else {
            continue;
        };
        search.push(hit);
        if search.should_finish() {
            let _ = child.kill().await;
            return Ok(true);
        }
    }
    Ok(false)
}

/// rg's own failure, unless the search stopped it on purpose or it simply found nothing
/// (exit code 1, which is how rg says "no matches").
fn check_status(
    stopped_at_limit: bool,
    status: std::process::ExitStatus,
    stderr: &str,
) -> Result<(), ToolError> {
    if stopped_at_limit || status.success() || status.code() == Some(1) {
        return Ok(());
    }
    let message = if stderr.trim().is_empty() {
        format!("ripgrep exited with {}", describe(status.code()))
    } else {
        stderr.trim().to_string()
    };
    Err(ToolError::execution("exit_code", message))
}

fn describe(code: Option<i32>) -> String {
    match code {
        Some(code) => format!("code {code}"),
        None => "on a signal".to_string(),
    }
}

/// rg's text fields: `text` when the bytes were UTF-8, `bytes` base64 when they were not.
fn decode_text(field: &Value) -> Option<String> {
    if let Some(text) = field["text"].as_str() {
        return Some(text.to_string());
    }
    let bytes = field["bytes"].as_str()?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(bytes)
        .ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

fn spawn_rg(
    search_path: &Path,
    is_directory: bool,
    request: &Request<'_>,
) -> Result<Child, ToolError> {
    // --no-config: the tool's contract must not depend on the user's RIPGREP_CONFIG_PATH.
    let mut command = Command::new("rg");
    command
        .arg("--no-config")
        .arg("--json")
        .arg("--line-number")
        .arg("--color=never")
        .arg("--hidden")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if request.ignore_case {
        command.arg("--ignore-case");
    }
    if request.literal {
        command.arg("--fixed-strings");
    }
    if let Some(glob) = request.glob {
        // rg never matches a leading "./" ("./src/*.ts" finds nothing), so it is dropped;
        // a leading "!" still negates.
        let glob = strip_leading_dot_slash(glob);
        command.arg("--glob").arg(glob);
    }
    if request.context > 0 {
        command.arg("--context").arg(request.context.to_string());
    }
    // rg roots --glob at its own working directory, so a directory search runs inside it,
    // and searches "." because rg canonicalizes its cwd.
    let cwd: Option<PathBuf> = if is_directory {
        Some(search_path.to_path_buf())
    } else {
        None
    };
    command.arg("--").arg(request.pattern).arg(if is_directory {
        ".".to_string()
    } else {
        search_path.display().to_string()
    });
    if let Some(cwd) = cwd.as_ref() {
        command.current_dir(cwd);
    }
    command.spawn().map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            ToolError::execution(
                "spawn_error",
                "ripgrep (rg) is not installed on this host, and grep is ripgrep",
            )
        } else {
            ToolError::execution("spawn_error", format!("starting ripgrep: {error}"))
        }
    })
}

fn strip_leading_dot_slash(glob: &str) -> String {
    let (negated, rest) = match glob.strip_prefix('!') {
        Some(rest) => ("!", rest),
        None => ("", glob),
    };
    format!("{negated}{}", rest.trim_start_matches("./"))
}

/// The matches as they are collected, and the state that decides when to stop.
struct Search {
    limit: usize,
    context: usize,
    is_directory: bool,
    search_path: PathBuf,
    lines: Vec<String>,
    lines_truncated: bool,
    matches: usize,
    output_bytes: usize,
    output_lines: usize,
    limit_hit: bool,
    trailing_context_end: usize,
    match_limit_reached: bool,
    last_file: Option<String>,
    finished: bool,
}

impl Search {
    fn new(limit: usize, context: usize, is_directory: bool, search_path: &Path) -> Self {
        Self {
            limit,
            context,
            is_directory,
            search_path: search_path.to_path_buf(),
            lines: Vec::new(),
            lines_truncated: false,
            matches: 0,
            output_bytes: 0,
            output_lines: 0,
            limit_hit: false,
            trailing_context_end: 0,
            match_limit_reached: false,
            last_file: None,
            finished: false,
        }
    }

    fn push(&mut self, hit: Hit) {
        let Hit {
            file: file_path,
            line: line_number,
            text: line_text,
            is_match,
        } = hit;
        if self.finished {
            return;
        }
        if !self.limit_hit {
            self.record(&file_path, line_number, &line_text, is_match);
            if !is_match {
                return;
            }
            self.matches += 1;
            if self.matches >= self.limit {
                self.limit_hit = true;
                self.trailing_context_end = line_number + self.context;
            }
            return;
        }
        // Past the limit, the last match's trailing context is still shown; anything else
        // is proof that the limit cut real results off.
        let same_file = self.last_file.as_deref() == Some(file_path.as_str());
        let in_window = same_file && line_number <= self.trailing_context_end;
        if in_window {
            self.record(&file_path, line_number, &line_text, false);
        }
        if is_match {
            self.match_limit_reached = true;
        }
        if self.match_limit_reached && !(in_window && line_number < self.trailing_context_end) {
            self.finished = true;
        }
    }

    fn record(&mut self, file_path: &str, line_number: usize, line_text: &str, is_match: bool) {
        self.last_file = Some(file_path.to_string());
        let relative = self.format_path(file_path);
        // Only the line terminator goes: a lone CR inside a line is content, as in read.
        let text = line_text.trim_end_matches(['\r', '\n']);
        let (text, cut) = truncate_line(text);
        if cut {
            self.lines_truncated = true;
        }
        let line = if is_match {
            format!("{relative}:{line_number}: {text}")
        } else {
            format!("{relative}-{line_number}- {text}")
        };
        if self.output_bytes.saturating_sub(1) <= DEFAULT_MAX_BYTES {
            self.lines.push(line.clone());
        }
        self.output_bytes += line.len() + 1;
        self.output_lines += 1;
    }

    fn format_path(&self, file_path: &str) -> String {
        if !self.is_directory {
            return Path::new(file_path)
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| file_path.to_string());
        }
        let absolute = self.search_path.join(file_path);
        match absolute.strip_prefix(&self.search_path) {
            Ok(relative) => relative.to_string_lossy().replace('\\', "/"),
            Err(_) => file_path.to_string(),
        }
    }

    fn should_finish(&self) -> bool {
        self.finished
    }

    fn finish(self) -> String {
        if self.matches == 0 {
            return "No matches found".to_string();
        }
        let raw = self.lines.join("\n");
        let mut truncation = truncate_head_with(&raw, usize::MAX, DEFAULT_MAX_BYTES);
        truncation.total_lines = self.output_lines;
        truncation.total_bytes = self.output_bytes.saturating_sub(1);
        let mut output = truncation.content.clone();

        let mut notices = Vec::new();
        if self.match_limit_reached {
            notices.push(format!(
                "{} matches limit reached. Use limit={} for more, or refine pattern",
                self.limit,
                self.limit * 2
            ));
        }
        if truncation.truncated {
            notices.push(format!("{} limit reached", format_size(DEFAULT_MAX_BYTES)));
        }
        if self.lines_truncated {
            notices.push(format!(
                "Some lines truncated to {GREP_MAX_LINE_LENGTH} chars. Use read tool to see full lines"
            ));
        }
        if !notices.is_empty() {
            output.push_str(&format!("\n\n[{}]", notices.join(". ")));
        }
        output
    }
}

/// `grep`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Grep;

impl Tool for Grep {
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
    use super::strip_leading_dot_slash;

    #[test]
    fn a_glob_loses_its_leading_dot_but_keeps_its_negation() {
        assert_eq!(strip_leading_dot_slash("./src/*.ts"), "src/*.ts");
        assert_eq!(strip_leading_dot_slash("!./src/*.ts"), "!src/*.ts");
        assert_eq!(strip_leading_dot_slash("src/*.ts"), "src/*.ts");
    }
}
