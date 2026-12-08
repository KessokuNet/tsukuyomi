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

use super::truncate::{DEFAULT_MAX_BYTES, format_size, truncate_head_with};
use super::{Args, EventSender, Session, ToolError, schema};

/// Results a search returns unless the call says otherwise.
const DEFAULT_LIMIT: usize = 1000;

/// What the model is told about `find`.
pub fn definition() -> tsukuyomi_core::ToolDef {
    tsukuyomi_core::ToolDef::new(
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
pub async fn call(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let pattern = args.text("pattern")?;
    let named = args.optional_text("path")?.unwrap_or(".");
    let limit = args
        .optional_number("limit")?
        .map(|limit| (limit as i64).max(1) as usize)
        .unwrap_or(DEFAULT_LIMIT);
    let search_path = session.resolve(named);
    if !search_path.is_dir() {
        return Err(ToolError::file_at(
            "not_found",
            &search_path,
            format!("Path not found: {}", search_path.display()),
        ));
    }
    let matcher = matcher(pattern)?;

    let mut results: Vec<String> = Vec::new();
    let mut result_limit_reached = false;
    let mut output_bytes = 0usize;
    let walker = WalkBuilder::new(&search_path)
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
        let relative = match entry.path().strip_prefix(&search_path) {
            Ok(relative) => relative,
            Err(_) => continue,
        };
        if is_git_internals(relative) {
            continue;
        }
        let posix = relative.to_string_lossy().replace('\\', "/");
        if !matcher.is_match(&posix) {
            continue;
        }
        if results.len() == limit {
            result_limit_reached = true;
            break;
        }
        output_bytes += posix.len() + 1;
        results.push(posix);
    }

    if results.is_empty() {
        return Ok(Value::String("No files found matching pattern".to_string()));
    }
    let mut truncation = truncate_head_with(&results.join("\n"), usize::MAX, DEFAULT_MAX_BYTES);
    truncation.total_lines = results.len();
    truncation.total_bytes = output_bytes.saturating_sub(1);
    let mut output = truncation.content.clone();
    let mut notices = Vec::new();
    if result_limit_reached {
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
    Ok(Value::String(output))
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
