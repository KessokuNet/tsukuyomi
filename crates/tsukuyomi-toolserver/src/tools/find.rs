//! `find`: files by glob, the way pots finds them.
//!
//! pots shells out to `fd`; this walks with the `ignore` crate instead — the engine behind
//! `fd`, `rg` and `git`, and a dependency that is already compiled for `grep`'s sibling
//! tools. The observable parts stay pots': the pattern is a glob relative to the search
//! directory, results are paths relative to it with `/` separators, `.gitignore` is
//! respected, hidden files are included, and the answer is cut at 1000 results or 50 KB
//! with the same notices.

use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};
use ignore::WalkBuilder;
use serde_json::{Value, json};
use tsukuyomi_core::ToolDef;

use super::truncate::{DEFAULT_MAX_BYTES, format_size, truncate_head_with};
use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// Results a search returns unless the call says otherwise.
const DEFAULT_LIMIT: usize = 1000;

/// What the model is told about `find`.
fn definition() -> ToolDef {
    ToolDef::new(
        "find",
        format!(
            "Search for files by glob pattern. Returns matching file paths relative to the search \
             directory. Respects .gitignore. Output is truncated to {DEFAULT_LIMIT} results or {}KB \
             (whichever is hit first).",
            DEFAULT_MAX_BYTES / 1024
        ),
        schema(
            json!({
                "pattern": {"type": "string", "description": "Glob pattern relative to the search directory, e.g. 'src/**/*.ts'. Without '/', e.g. '*.ts', it matches file names at any depth"},
                "path": {"type": "string", "description": "Directory to search in (default: current directory)"},
                "limit": {"type": "number", "description": "Maximum number of results (default: 1000)"},
            }),
            &["pattern"],
        ),
    )
}

/// Find files.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let request = Request::parse(arguments)?;
    let search_path = session.resolve(request.named);
    if !search_path.is_dir() {
        return Err(ToolError::file_at(
            "not_found",
            &search_path,
            format!("Path not found: {}", search_path.display()),
        ));
    }
    let found = collect(&search_path, &matcher(request.pattern)?, request.limit);
    if found.paths.is_empty() {
        return Ok(Value::String("No files found matching pattern".to_string()));
    }
    Ok(Value::String(render(&found, request.limit)))
}

/// A `find` call, as its arguments spell it.
struct Request<'a> {
    pattern: &'a str,
    named: &'a str,
    limit: usize,
}

impl<'a> Request<'a> {
    fn parse(arguments: &'a Value) -> Result<Self, ToolError> {
        let args = Args::new(arguments);
        Ok(Self {
            pattern: args.text("pattern")?,
            named: args.optional_text("path")?.unwrap_or("."),
            limit: args
                .optional_number("limit")?
                .map(|limit| (limit as i64).max(1) as usize)
                .unwrap_or(DEFAULT_LIMIT),
        })
    }
}

/// What a walk found: the matching paths, the bytes they come to, and whether the limit cut
/// the walk short.
struct Found {
    paths: Vec<String>,
    bytes: usize,
    limit_reached: bool,
}

/// Walk `search_path`, keeping what `matcher` matches, and stop at `limit` results.
fn collect(search_path: &Path, matcher: &GlobMatcher, limit: usize) -> Found {
    let mut found = Found {
        paths: Vec::new(),
        bytes: 0,
        limit_reached: false,
    };
    let walker = WalkBuilder::new(search_path)
        // pots passes --hidden: a dotfile is a file like any other.
        .hidden(false)
        // pots passes --no-require-git outside a repository: .gitignore counts either way.
        .require_git(false)
        .build();
    for entry in walker {
        let Ok(entry) = entry else { continue };
        if entry.path() == search_path {
            continue;
        }
        let Ok(relative) = entry.path().strip_prefix(search_path) else {
            continue;
        };
        if is_git_internals(relative) {
            continue;
        }
        let posix = relative.to_string_lossy().replace('\\', "/");
        if !matcher.is_match(&posix) {
            continue;
        }
        // Checked after a match, so `limit_reached` means one file more than was shown:
        // the difference between "that is all" and "there is more".
        if found.paths.len() == limit {
            found.limit_reached = true;
            break;
        }
        found.bytes += posix.len() + 1;
        found.paths.push(posix);
    }
    found
}

/// The answer: the paths, cut at the byte cap, with the notices pots gives.
fn render(found: &Found, limit: usize) -> String {
    let joined = found.paths.join("\n");
    let mut truncation = truncate_head_with(&joined, usize::MAX, DEFAULT_MAX_BYTES);
    truncation.total_lines = found.paths.len();
    truncation.total_bytes = found.bytes.saturating_sub(1);
    let mut output = truncation.content.clone();
    let mut notices = Vec::new();
    if found.limit_reached {
        notices.push(format!(
            "{limit} results limit reached. Use limit={} for more, or refine pattern",
            limit * 2
        ));
    }
    if truncation.truncated {
        notices.push(format!("{} limit reached", format_size(DEFAULT_MAX_BYTES)));
    }
    if !notices.is_empty() {
        output.push_str(&format!("\n\n[{}]", notices.join(". ")));
    }
    output
}

/// `.git` is a database, not the user's files.
fn is_git_internals(relative: &Path) -> bool {
    relative
        .components()
        .next()
        .map(|first| first.as_os_str() == ".git")
        .unwrap_or(false)
}

/// pots' fd and glob rule: a lowercase pattern matches case-insensitively (fd's smart
/// case), and `/` in the pattern anchors it at the search path.
fn matcher(pattern: &str) -> Result<GlobMatcher, ToolError> {
    let pattern = pattern.trim_start_matches("./");
    let smart_case = !pattern.chars().any(|character| character.is_uppercase());
    GlobBuilder::new(pattern)
        .literal_separator(false)
        .case_insensitive(smart_case)
        .build()
        .map(|glob| glob.compile_matcher())
        .map_err(|error| ToolError::protocol(format!("{pattern} is not a glob pattern: {error}")))
}

/// `find`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Find;

impl Tool for Find {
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
