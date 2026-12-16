//! A model with no network and a tool with no dependencies, for proving the loop offline.
//!
//! The interesting property of the loop is not that it answers — it is that a run killed
//! between a tool call and the model call after it finishes correctly in another process,
//! with the tool executed **once**. Proving that needs a model that answers the same way
//! every time, and a tool whose executions can be counted, so this module is both:
//!
//! * [`OfflineModel`] — a [`Model`] whose answer depends only on the request: no tool
//!   result in the history means "call `note`", a tool result means "say what you did".
//! * [`NoteToolHost`] — a [`ToolHost`] with one tool, `note`, that appends a line to a
//!   file. The file *is* the count: one line, one execution.
//!
//! [`half`] runs a turn up to the moment after its first tool batch is checkpointed and
//! stops there, as if the process had been killed; [`finish`] runs the same turn to `Done`.
//! The `tsukuyomi` binary exposes them as hidden subcommands, which is how
//! `tests/resume.rs` gets a real process boundary rather than a simulated one.

use std::io::Write;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use rig_core::completion::{CompletionRequest, Usage};
use tsukuyomi_core::model::has_tool_result;
use tsukuyomi_core::{
    Driver, Error, FileRunStore, Model, ModelReply, Outcome, Result, RunConfig, Stop, ToolDef,
    ToolHost,
};

/// The conversation the offline turn is driven in.
pub const CONVERSATION: &str = "offline";

/// The prompt that starts it.
pub const PROMPT: &str = "Write one note.";

/// What the stub model says once the note is written.
pub const ANSWER: &str = "wrote the note once";

/// A model that calls `note` twice in one batch, for the mid-batch kill test:
/// the first process dies after the first call's checkpoint, and the second must
/// run only the second call.
pub struct TwoNoteModel;

#[async_trait]
impl Model for TwoNoteModel {
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply> {
        println!(
            "offline-model: asked with {} messages, tool result present: {}",
            request.chat_history.len(),
            has_tool_result(&request)
        );
        if has_tool_result(&request) {
            Ok(ModelReply::text(ANSWER).with_usage(Usage::default()))
        } else {
            ModelReply::tool_calls(vec![
                ("call-1", "note", serde_json::json!({ "text": "first" })),
                ("call-2", "note", serde_json::json!({ "text": "second" })),
            ])
        }
    }
}

/// A model that answers from the request alone.
pub struct OfflineModel;

#[async_trait]
impl Model for OfflineModel {
    async fn complete(&self, request: CompletionRequest) -> Result<ModelReply> {
        // A line per call, and the history it was asked with: the test reads these to see
        // *when* the second process asked, and with what already behind it.
        println!(
            "offline-model: asked with {} messages, tool result present: {}",
            request.chat_history.len(),
            has_tool_result(&request)
        );
        let preamble = request
            .chat_history
            .first()
            .map(|message| serde_json::to_string(&**message).unwrap_or_default())
            .unwrap_or_default();
        if preamble.contains("context summarization") {
            return Ok(ModelReply::text("SUMMARY: offline summary"));
        }
        if has_tool_result(&request) {
            Ok(ModelReply::text(ANSWER).with_usage(Usage::default()))
        } else {
            ModelReply::tool_call(
                "call-1",
                "note",
                serde_json::json!({ "text": "hello from a stub model" }),
            )
        }
    }
}

/// A tool host with one tool, `note`, which appends a line to `log`.
pub struct NoteToolHost {
    log: PathBuf,
}

impl NoteToolHost {
    /// A host writing to `log`.
    pub fn new(log: impl Into<PathBuf>) -> Self {
        Self { log: log.into() }
    }

    /// How many times the note has been written, by reading the log.
    pub fn executions(log: &Path) -> std::io::Result<usize> {
        match std::fs::read_to_string(log) {
            Ok(text) => Ok(text.lines().count()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl ToolHost for NoteToolHost {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new(
            "note",
            "Append one line to the run's log. Calling it twice writes twice.",
            serde_json::json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"]
            }),
        )])
    }

    async fn execute(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        if name != "note" {
            return Err(Error::Tool(format!("this host has no tool `{name}`")));
        }
        let text = arguments
            .get("text")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::Tool("`note` needs a string `text`".to_string()))?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log)?;
        writeln!(file, "note: {text}")?;
        // An append that was not flushed is not a side effect that survives a `kill -9`,
        // which is exactly the boundary the test cares about.
        file.sync_all()?;
        Ok(serde_json::json!({ "written": text }))
    }
}

/// Where an offline turn keeps its store and its log.
#[derive(Debug, Clone)]
pub struct Directory {
    /// The directory itself.
    pub root: PathBuf,
}

impl Directory {
    /// The directory at `root`, created if it is not there.
    pub fn new(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    /// The store.
    fn store(&self) -> FileRunStore {
        FileRunStore::new(self.root.join("store"))
    }

    /// The log the `note` tool appends to.
    pub fn log(&self) -> PathBuf {
        self.root.join("tools.log")
    }
}

/// Run the two-note turn to just after its first tool call is answered and
/// checkpointed — mid-batch, second call still open — then stop.
pub async fn mid(root: impl AsRef<Path>) -> stable_eyre::Result<Outcome> {
    drive_two(root.as_ref(), Stop::AfterFirstToolCall).await
}

/// Run the two-note turn to `Done`, resuming whatever the store holds.
pub async fn finish_two(root: impl AsRef<Path>) -> stable_eyre::Result<Outcome> {
    drive_two(root.as_ref(), Stop::AtDone).await
}

async fn drive_two(root: &Path, stop: Stop) -> stable_eyre::Result<Outcome> {
    let directory = Directory::new(root)?;
    let store = directory.store();
    let host = NoteToolHost::new(directory.log());
    let model = TwoNoteModel;
    let spec = RunSpec {
        preamble: Some(
            "You are the offline half of a resumption test. Call `note` twice, then answer."
                .to_string(),
        ),
        ..RunSpec::default()
    };
    let config = RunConfig::new(spec).with_tools(&host.definitions().await?)?;
    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config, PROMPT, stop)
        .await?;
    println!(
        "offline: {} status={:?} model_calls={} tool_batches={}",
        if outcome.resumed { "resumed" } else { "started" },
        outcome.status,
        outcome.model_calls,
        outcome.tool_batches
    );
    match &outcome.response {
        Some(response) => println!("offline: answer: {}", response.output()),
        None => println!("offline: left in flight, checkpointed"),
    }
    Ok(outcome)
}

/// Run the offline turn to just after its first tool batch is checkpointed, then stop.
pub async fn half(root: impl AsRef<Path>) -> stable_eyre::Result<Outcome> {
    drive(root.as_ref(), Stop::AfterFirstToolBatch).await
}

/// Run the offline turn to `Done`, resuming whatever the store holds.
pub async fn finish(root: impl AsRef<Path>) -> stable_eyre::Result<Outcome> {
    drive(root.as_ref(), Stop::AtDone).await
}

async fn drive(root: &Path, stop: Stop) -> stable_eyre::Result<Outcome> {
    let directory = Directory::new(root)?;
    let store = directory.store();
    let host = NoteToolHost::new(directory.log());
    let model = OfflineModel;

    let spec = RunSpec {
        preamble: Some(
            "You are the offline half of a resumption test. Call `note` once, then answer."
                .to_string(),
        ),
        ..RunSpec::default()
    };
    let config = RunConfig::new(spec).with_tools(&host.definitions().await?)?;

    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config, PROMPT, stop)
        .await?;

    println!(
        "offline: {} status={:?} model_calls={} tool_batches={}",
        if outcome.resumed {
            "resumed"
        } else {
            "started"
        },
        outcome.status,
        outcome.model_calls,
        outcome.tool_batches
    );
    match &outcome.response {
        Some(response) => println!("offline: answer: {}", response.output()),
        None => println!("offline: left in flight, checkpointed"),
    }
    Ok(outcome)
}
