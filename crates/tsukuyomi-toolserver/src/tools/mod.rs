//! The tools a host serves, and the way a call reaches one.
//!
//! # The built-ins, and where they come from
//!
//! These tools already exist, and
//! their JSON shapes are what models and code-mode scripts are written against, so
//! this crate keeps them:
//!
//! | tool | kept as established | deliberately different |
//! |------|------------------|------------------------|
//! | `read` | `path`/`offset` (1-indexed)/`limit`, 2000 lines or 50 KB truncated from the head, the same continuation notices, images as an `{type, data, mimeType}` block, by file or by http(s) URL (20 MiB cap, non-image URLs refused) | no image resizing; a BOM is dropped instead of shown |
//! | `write` | creates parents, overwrites, `Successfully wrote to <path>` | — |
//! | `edit` | exact text only, every `oldText` unique and non-overlapping, the error wording verbatim | no fuzzy fallback (a retry with normalized quotes, dashes and trailing space is absent); no diff in the answer |
//! | `grep` | runs `rg --json` with the established flags, its output format `path:line: text`, the match limit, context window and truncation notices | — |
//! | `find` | glob relative to the search path, paths relative to it, 1000 results, the same notices | walks with the `ignore` crate instead of `fd` (fd is not installed everywhere, `ignore` is the engine behind it), `.git` itself is skipped |
//! | `bash` | `bash -c`, combined stdout and stderr, the last 2000 lines or 50 KB retained, the full output spilled to a file when it is cut, `timeout` in seconds | notices (`Full output: …`, `Command exited with code N`) go in the text, because the wire has no diagnostics channel; output streams as `event` frames while the command runs |
//!
//! # What a call answers
//!
//! The `value` of a `result` frame is one JSON value, and it is the shape defined for
//! the tool where one is defined: `read` a string (or the image block), `write` a string,
//! `grep` and `find` their text, `bash` the `{output, truncated, fullOutputPath?,
//! exitCode}`. `edit` has no shape of its own — its message goes in the content
//! and a diff in `details` — so it answers `{output, path, replacements, firstChangedLine}`.

pub mod bash;
pub mod edit;
pub mod find;
pub mod grep;
pub mod python;
pub mod read;
pub mod truncate;
pub mod write;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;
use tsukuyomi_core::ToolDef;

/// Which of a command's two streams a chunk came on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    /// Standard output.
    Stdout,
    /// Standard error.
    Stderr,
}

impl Stream {
    /// The word the wire uses for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Stream::Stdout => "stdout",
            Stream::Stderr => "stderr",
        }
    }
}

/// Where a running tool puts the output it produces before it answers.
///
/// A tool call answers in one frame, but a command writes as it goes: `bash` sends this
/// side chunk by chunk, and the server turns each into an `event` frame for the call it
/// belongs to.
pub type EventSender = UnboundedSender<(Stream, String)>;

/// What a connection's calls run as: where, and with whose environment.
#[derive(Debug, Clone, Default)]
pub struct Session {
    /// The working directory relative paths resolve against and commands run in.
    pub cwd: PathBuf,
    /// The environment overlaid on the host's own for every command.
    pub shell_env: BTreeMap<String, String>,
    /// The bot whose commands these are, when the client named one.
    pub bot: Option<String>,
}

impl Session {
    /// A session in `cwd`.
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            shell_env: BTreeMap::new(),
            bot: None,
        }
    }

    /// The path a tool argument names, as this session sees it: absolute stays, relative
    /// joins the working directory, and a leading `~/` is the host's home.
    pub fn resolve(&self, path: &str) -> PathBuf {
        if let Some(home) = std::env::var_os("HOME") {
            if let Some(rest) = path.strip_prefix("~/") {
                return PathBuf::from(home).join(rest);
            }
            if path == "~" {
                return PathBuf::from(home);
            }
        }
        let path = Path::new(path);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.cwd.join(path)
        }
    }
}

/// Which kind of failure a call had, as the wire's `WireError.kind` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A file could not be read, written or found.
    File,
    /// A command or a process failed.
    Execution,
    /// The call itself made no sense: an unknown method, an argument of the wrong shape.
    Protocol,
}

impl Kind {
    /// The word the wire uses for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::File => "file",
            Kind::Execution => "execution",
            Kind::Protocol => "protocol",
        }
    }
}

/// A tool call that failed, in the shape the wire carries it.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct ToolError {
    /// File, execution or protocol.
    pub kind: Kind,
    /// The error class's own code, such as `not_found`, `timeout` or `protocol`.
    pub code: String,
    /// What went wrong, in the words a model should read.
    pub message: String,
    /// The file it was about, when it was about one.
    pub path: Option<String>,
    /// Where a command's complete output went, for a failure that carries one.
    pub spill_path: Option<String>,
}

impl ToolError {
    /// A file failure.
    pub fn file(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind: Kind::File,
            code: code.into(),
            message: message.into(),
            path: None,
            spill_path: None,
        }
    }

    /// A file failure about one path.
    pub fn file_at(
        code: impl Into<String>,
        path: impl AsRef<Path>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            path: Some(path.as_ref().display().to_string()),
            ..Self::file(code, message)
        }
    }

    /// A command or process failure.
    pub fn execution(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind: Kind::Execution,
            code: code.into(),
            message: message.into(),
            path: None,
            spill_path: None,
        }
    }

    /// A call this host cannot take.
    pub fn protocol(message: impl Into<String>) -> Self {
        Self {
            kind: Kind::Protocol,
            code: "protocol".to_string(),
            message: message.into(),
            path: None,
            spill_path: None,
        }
    }

    /// This failure with its message masked: an error can quote the text it failed on,
    /// and that text crosses back to the model like any other output. Its path and spill
    /// path are locators this host generated for the caller, not output, and stay.
    pub fn masked(mut self, masker: &crate::mask::Masker) -> Self {
        self.message = masker.mask(&self.message);
        self
    }

    /// The same failure, carrying where a command's complete output went.
    pub fn with_spill(mut self, spill_path: Option<String>) -> Self {
        self.spill_path = spill_path;
        self
    }
}

/// A tool call's arguments, checked as they are read.
///
/// the same thing is done in `Args`: a client this host does
/// not recognise is a mistake, not a caller, so a wrong shape is a protocol failure with
/// the key's name in it.
#[derive(Debug, Clone, Copy)]
pub struct Args<'a> {
    value: &'a Value,
}

impl<'a> Args<'a> {
    /// The arguments of a call.
    pub fn new(value: &'a Value) -> Self {
        Self { value }
    }

    /// One raw argument, when it is there and not null.
    pub fn get(&self, key: &str) -> Option<&'a Value> {
        self.value.get(key).filter(|value| !value.is_null())
    }

    /// A string.
    pub fn text(&self, key: &str) -> Result<&'a str, ToolError> {
        match self.get(key) {
            Some(Value::String(text)) => Ok(text),
            Some(_) => Err(ToolError::protocol(format!("{key} is not a string"))),
            None => Err(ToolError::protocol(format!("{key} is required"))),
        }
    }

    /// A string, when it was given.
    pub fn optional_text(&self, key: &str) -> Result<Option<&'a str>, ToolError> {
        match self.get(key) {
            Some(Value::String(text)) => Ok(Some(text)),
            Some(_) => Err(ToolError::protocol(format!("{key} is not a string"))),
            None => Ok(None),
        }
    }

    /// A number.
    pub fn number(&self, key: &str) -> Result<f64, ToolError> {
        match self.get(key) {
            Some(Value::Number(number)) => number
                .as_f64()
                .filter(|number| number.is_finite())
                .ok_or_else(|| ToolError::protocol(format!("{key} is not a number"))),
            Some(_) => Err(ToolError::protocol(format!("{key} is not a number"))),
            None => Err(ToolError::protocol(format!("{key} is required"))),
        }
    }

    /// A number, when it was given.
    pub fn optional_number(&self, key: &str) -> Result<Option<f64>, ToolError> {
        match self.get(key) {
            Some(_) => Ok(Some(self.number(key)?)),
            None => Ok(None),
        }
    }

    /// A boolean, when it was given.
    pub fn optional_bool(&self, key: &str) -> Result<bool, ToolError> {
        match self.get(key) {
            Some(Value::Bool(value)) => Ok(*value),
            Some(_) => Err(ToolError::protocol(format!("{key} is not a boolean"))),
            None => Ok(false),
        }
    }

    /// A list.
    pub fn array(&self, key: &str) -> Result<&'a Vec<Value>, ToolError> {
        match self.get(key) {
            Some(Value::Array(values)) => Ok(values),
            Some(_) => Err(ToolError::protocol(format!("{key} is not a list"))),
            None => Err(ToolError::protocol(format!("{key} is required"))),
        }
    }
}

/// The future a tool answers with, borrowing the session and the arguments it was called
/// with.
pub(crate) type RunFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, ToolError>> + Send + 'a>>;

/// One tool: what the model is told about it, and what a call runs.
///
/// This is a trait rather than a pair of functions per module because the pairing *is* the
/// rule: a definition and the code that answers it belong to one object, so a name cannot
/// be advertised with another tool's implementation behind it. It also makes an MCP tool
/// the same kind of thing as a built-in — [`Registry`] holds `dyn Tool` and no longer
/// distinguishes them.
///
/// The definition is static in substance (a built-in's never changes, and an MCP server's
/// was fixed when it described itself), but it is a method, not an associated function,
/// for two reasons: a `dyn Tool` cannot call one, and an MCP tool's name is data rather
/// than a constant. Every built-in is a unit struct, so the receiver costs nothing.
pub(crate) trait Tool: Send + Sync {
    /// The name, description and schema the model is given.
    fn definition(&self) -> ToolDef;

    /// Run one call.
    fn call<'a>(
        &'a self,
        session: &'a Session,
        arguments: &'a Value,
        events: Option<&'a EventSender>,
    ) -> RunFuture<'a>;
}

/// One tool, with its definition resolved once: the catalog is read on every greeting and
/// every `tool.list`, and a call looks its tool up by name.
struct Entry {
    definition: ToolDef,
    tool: Box<dyn Tool>,
}

/// The tools a host serves.
///
/// Built-in definitions are fixed; [`Registry::with_mcp`] adds what this host's own MCP
/// servers describe, under `<server>.<tool>` names, so the catalog the greeting carries is
/// complete and the agent side only has to prefix the host.
pub struct Registry {
    entries: Vec<Entry>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_list()
            .entries(self.entries.iter().map(|entry| &entry.definition.name))
            .finish()
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::builtin()
    }
}

impl Registry {
    /// The six built-ins, and `python_codemode` beside them.
    pub fn builtin() -> Self {
        Self::of(vec![
            Box::new(read::Read),
            Box::new(write::Write),
            Box::new(edit::Edit),
            Box::new(grep::Grep),
            Box::new(find::Find),
            Box::new(bash::Bash),
            Box::new(python::PythonCodeMode),
        ])
    }

    /// The registry a config describes: the built-ins plus every MCP server it names.
    ///
    /// The one construction path startup and reload share, so the two cannot drift.
    /// An empty `mcp` list is just the built-ins: `connect` of nothing is an empty host
    /// and `with_mcp` then adds nothing.
    pub async fn from_config(config: &crate::config::Config) -> Self {
        Self::builtin().with_mcp(std::sync::Arc::new(
            crate::mcp::McpHost::connect(&config.mcp).await,
        ))
    }

    /// A registry of `tools`, each with its definition resolved once.
    fn of(tools: Vec<Box<dyn Tool>>) -> Self {
        Self {
            entries: tools
                .into_iter()
                .map(|tool| Entry {
                    definition: tool.definition(),
                    tool,
                })
                .collect(),
        }
    }

    /// Add the tools of this host's own MCP servers, as `<server>.<tool>`.
    ///
    /// A name a built-in already has is left alone: the host's own tools are what it
    /// promises, and an MCP server cannot take `read` away from it.
    pub fn with_mcp(mut self, mcp: std::sync::Arc<crate::mcp::McpHost>) -> Self {
        for (server, tool, definition) in mcp.catalog() {
            if self.contains(&definition.name) {
                continue;
            }
            let served = crate::mcp::McpTool::new(
                std::sync::Arc::clone(&mcp),
                definition.clone(),
                server,
                tool,
            );
            self.entries.push(Entry {
                definition,
                tool: Box::new(served),
            });
        }
        self
    }

    /// The definitions to advertise, in the greeting and from `tool.list`.
    pub fn definitions(&self) -> Vec<ToolDef> {
        self.entries
            .iter()
            .map(|entry| entry.definition.clone())
            .collect()
    }

    /// Whether a tool of this name is served.
    pub fn contains(&self, name: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.definition.name == name)
    }

    /// Run one tool call, its answer masked before it reaches the caller.
    ///
    /// This is one of the two choke points in [`crate::mask`]'s accounting: a call's
    /// result and failure message are masked here, so a `python_codemode` script is
    /// handed masked tool results and cannot re-encode a raw secret into its own
    /// answer. The server masks again over the wire with its wider set of known
    /// values (this host's config file, the socket token); masking is idempotent.
    /// Streamed output is not this method's to mask — it goes through the server's
    /// stream masker, which can hold a tail back across chunks.
    pub fn call<'a>(
        &'a self,
        name: &'a str,
        arguments: &'a Value,
        session: &'a Session,
        events: Option<&'a EventSender>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, ToolError>> + Send + 'a>>
    {
        // `python_codemode` is dispatched here rather than through its entry, so
        // the runner receives this registry — the catalog a script calls through
        // is exactly the one the model was offered, MCP tools included. This
        // registry contains the Python entry, so the entry itself needs no handle
        // to it. The future is boxed because scripts call back into this method:
        // an unboxed recursive `async fn` would be infinitely sized.
        let masker = session_masker(session);
        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Value, ToolError>> + Send + 'a>,
        > = if name == "python_codemode" {
            Box::pin(python::run(self, session, arguments))
        } else {
            Box::pin(self.call_entry(name, arguments, session, events))
        };
        Box::pin(async move {
            future
                .await
                .map(|value| masker.mask_value(&value))
                .map_err(|error| error.masked(&masker))
        })
    }

    /// The entry a call to `name` runs: the tool registered under exactly that
    /// name, or the tool whose registered name is the one-level alias below.
    ///
    /// MCP tools are registered as `<server>.<tool>`, but dots are not valid in
    /// provider tool-name grammars, so a model names such a tool through
    /// `python_codemode` by flattening the dot to an underscore:
    /// `tools.frankfurter_list_currencies(...)` for `frankfurter.list_currencies`.
    /// Python attribute access can never produce the dot in one segment either.
    /// Resolution lives here, the one place that knows the real names, so the
    /// wire and a codemode script get the same aliases and the Python bridge
    /// can stay dumb. When no exact match exists, each underscore is tried as
    /// the dot from left to right — replacing the first underscore, then the
    /// second, and so on — and the first split that names a registered tool
    /// wins. Splitting at the first underscore is the natural flattening
    /// (`<server>` rarely contains one, `<tool>` often does); later splits
    /// simply do not match unless a server name itself carries an
    /// underscore. Only one underscore is ever replaced, and names are not
    /// case-folded: they are case-sensitive everywhere else in the system.
    fn entry_for(&self, name: &str) -> Option<&Entry> {
        if let Some(entry) = self
            .entries
            .iter()
            .find(|entry| entry.definition.name == name)
        {
            return Some(entry);
        }
        for (index, _) in name.match_indices('_') {
            if index == 0 || index + 1 >= name.len() {
                continue;
            }
            let candidate = format!("{}.{}", &name[..index], &name[index + 1..]);
            if let Some(entry) = self
                .entries
                .iter()
                .find(|entry| entry.definition.name == candidate.as_str())
            {
                return Some(entry);
            }
        }
        // Retroactive migration: older tool calls used `<server>.<tool>`
        // (and any other non-`[a-zA-Z0-9_-]` spelling); the registry now
        // serves `<server>__<tool>` with the rest sanitized. Map the old
        // name onto the new one so a run suspended on the old spelling still
        // resolves.
        let mut migrated = String::new();
        for c in name.chars() {
            if c == '.' {
                migrated.push_str("__");
            } else if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                migrated.push(c);
            } else {
                migrated.push('_');
            }
        }
        if migrated != name
            && let Some(entry) = self
                .entries
                .iter()
                .find(|entry| entry.definition.name == migrated.as_str())
        {
            return Some(entry);
        }
        None
    }

    async fn call_entry(
        &self,
        name: &str,
        arguments: &Value,
        session: &Session,
        events: Option<&EventSender>,
    ) -> Result<Value, ToolError> {
        let entry = self
            .entry_for(name)
            .ok_or_else(|| ToolError::protocol(format!("no such tool: {name}")))?;
        entry.tool.call(session, arguments, events).await
    }
}

/// A tool's schema: every built-in takes an object, and unknown keys are passed over as
/// they are passed over (`{open: true}`), so a caller that adds a hint does not fail.
pub(crate) fn schema(properties: Value, required: &[&str]) -> Value {
    let mut object = json!({
        "type": "object",
        "properties": properties,
        "additionalProperties": true,
    });
    if !required.is_empty() {
        object["required"] = json!(required);
    }
    object
}

/// The masker for one session's calls: the values of this process's secret-named
/// environment and of the shell environment the client greeted with, over the shape
/// layer every masker carries. Built per call — an environment is a few dozen pairs,
/// and a call that spawns processes dwarfs the scan.
fn session_masker(session: &Session) -> crate::mask::Masker {
    crate::mask::Masker::from_env_pairs(
        std::env::vars_os()
            .map(|(name, value)| {
                (
                    name.to_string_lossy().into_owned(),
                    value.to_string_lossy().into_owned(),
                )
            })
            .chain(
                session
                    .shell_env
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone())),
            ),
    )
}
