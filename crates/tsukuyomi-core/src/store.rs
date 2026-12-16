//! Where a run and a conversation are kept between processes.
//!
//! One conversation id names one pair of things: the **run in flight** (a [`Checkpoint`],
//! so a crash costs one model call and never a tool) and the **conversation** (the finished
//! turns' messages, which the loop owns rather than rig — a rig run is one turn, a
//! conversation outlives it).
//!
//! The two are written **together or not at all** ([`RunStore::save`] takes both at once),
//! and that is the whole point of the trait's shape: a store that could write one without
//! the other can lose a turn (messages written, run not cleared: the next turn resumes and
//! repeats it) or replay one (run cleared, messages not written: the turn is gone from the
//! history). There is no `save_run` and no `save_conversation` here for that reason — the
//! pair is the unit.
//!
//! In particular the **end of a turn** is one save: the run in flight is cleared and the
//! finished turn is appended to the conversation in a single act.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use rig_core::completion::Message;

use crate::compact::Summary;
use crate::error::{Error, Result};
use crate::run::Checkpoint;

/// Everything a store holds for one conversation.
#[derive(Debug, Clone, Default)]
pub struct Stored {
    /// The run a previous process left in flight, if it left one.
    pub run: Option<Checkpoint>,
    /// The finished turns so far: what a new run is seeded with.
    pub messages: Vec<Message>,
    /// The latest summary compaction in force, when one has been recorded:
    /// the span it covers is still in `messages`, and stops being sent
    /// (see [`crate::compact::projected`]).
    pub summary: Option<Summary>,
}

/// The pair a save writes.
#[derive(Debug, Clone, Copy)]
pub struct TurnState<'a> {
    /// The run in flight after this save; `None` clears it, which is what the end of a
    /// turn does.
    pub run: Option<&'a Checkpoint>,
    /// The conversation after this save: finished turns only, never the turn in flight
    /// (a run holds its own transcript, and writing it here too would double it when the
    /// run ends).
    pub messages: &'a [Message],
    /// Why this save ends in failure, when it ends that way: the run above is
    /// cleared exactly as [`TurnState::finished`] clears it, but the store
    /// records the ending as a failure carrying this text instead of a clean
    /// finish. `None` for a save that is in flight or finished.
    pub error: Option<&'a str>,
}

impl<'a> TurnState<'a> {
    /// A save of `run` with the conversation unchanged.
    pub fn in_flight(run: &'a Checkpoint, messages: &'a [Message]) -> Self {
        Self {
            run: Some(run),
            messages,
            error: None,
        }
    }

    /// A save that ends a turn: the run cleared and `messages` kept.
    pub fn finished(messages: &'a [Message]) -> Self {
        Self {
            run: None,
            messages,
            error: None,
        }
    }

    /// A save that ends a turn in failure: the run cleared and `messages`
    /// kept, exactly as [`TurnState::finished`], but recorded as failed with
    /// `error` as the reason — so a turn whose model call was refused does
    /// not stay in flight, replaying the same refusal into every later turn
    /// of the conversation.
    pub fn failed(messages: &'a [Message], error: &'a str) -> Self {
        Self {
            run: None,
            messages,
            error: Some(error),
        }
    }
}

/// Run state and conversation history, by conversation id.
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Read the run in flight and the conversation in one look, so that what a process
    /// resumes from cannot be half of one save and half of the next.
    async fn load(&self, conversation: &str) -> Result<Stored>;

    /// Write the run state and the conversation **as one act**: either both are kept or
    /// neither is, whatever fails in between.
    async fn save(&self, conversation: &str, state: TurnState<'_>) -> Result<()>;

    /// Record a summary compaction for `conversation`, durably and on its own:
    /// the transcript is not written here at all, so recording one cannot
    /// lose or reorder an entry, and a summary whose span was already
    /// superseded is refused rather than recorded over a newer one.
    ///
    /// The default refuses: a store that keeps no summaries says so, and the
    /// caller falls back to the unsummarized context with the refusal
    /// reported, never to a silently dropped compaction.
    async fn record_summary(&self, conversation: &str, summary: &Summary) -> Result<()> {
        let _ = (conversation, summary);
        Err(Error::Store(
            "this store does not keep conversation summaries".to_string(),
        ))
    }
}

/// A [`RunStore`] of files: `<root>/<conversation>.json`, holding both of the pair.
///
/// One file rather than two because one rename is atomic and two are not: the reference
/// implementation has to have the property the trait promises, or it is an example of the
/// bug. Written with blocking I/O — a checkpoint is a few kilobytes — into a temporary
/// file which is then renamed over the old one, so a crash leaves the previous state
/// intact rather than half of a new one.
///
/// For tests, for a single machine, and as the shape the database store is checked
/// against.
#[derive(Debug, Clone)]
pub struct FileRunStore {
    root: PathBuf,
}

impl FileRunStore {
    /// A store rooted at `root`, which is created when something is written.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Where the store writes.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The file one conversation lives in.
    pub fn path(&self, conversation: &str) -> PathBuf {
        self.root.join(format!("{}.json", file_stem(conversation)))
    }
}

#[derive(serde::Serialize, serde::Deserialize, Default)]
struct FileContents {
    /// The checkpoint's own JSON (rig's text), kept as text: see [`Checkpoint::to_json`].
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<String>,
    #[serde(default)]
    messages: Vec<Message>,
    /// The summary in force, when one was recorded. Files written before
    /// summaries existed have none, and read back as none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    summary: Option<Summary>,
    /// Why the last turn ended in failure, when it did: written by a
    /// [`TurnState::failed`] save, cleared by the next save that is not one.
    /// Loaded by nobody — the run it belonged to is gone — it is the file
    /// store's record of how the turn ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl FileRunStore {
    /// What one conversation's file holds, read whole.
    fn read(&self, conversation: &str) -> Result<FileContents> {
        let path = self.path(conversation);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(FileContents::default());
            }
            Err(error) => return Err(Error::Store(format!("{}: {error}", path.display()))),
        };
        serde_json::from_str(&text).map_err(|error| {
            Error::Store(format!(
                "{} is not a stored conversation: {error}",
                path.display()
            ))
        })
    }

    /// Write `contents` for `conversation`, atomically: beside, then renamed over,
    /// so a crash leaves the previous file intact rather than half of a new one.
    fn write(&self, conversation: &str, contents: &FileContents) -> Result<()> {
        let path = self.path(conversation);
        std::fs::create_dir_all(&self.root)?;
        let temporary = path.with_extension("json.new");
        std::fs::write(&temporary, serde_json::to_vec_pretty(contents)?)?;
        std::fs::rename(&temporary, &path)?;
        Ok(())
    }
}

#[async_trait]
impl RunStore for FileRunStore {
    async fn load(&self, conversation: &str) -> Result<Stored> {
        let contents = self.read(conversation)?;
        Ok(Stored {
            run: match contents.run {
                Some(json) => Some(Checkpoint::from_json(&json)?),
                None => None,
            },
            messages: contents.messages,
            summary: contents.summary,
        })
    }

    async fn save(&self, conversation: &str, state: TurnState<'_>) -> Result<()> {
        // The pair is rewritten whole, but a summary is not part of a turn's save:
        // what is stored stands unless a compaction recorded a newer one, so a
        // save never quietly un-records a summary it did not know about.
        let summary = self.read(conversation)?.summary;
        let contents = FileContents {
            run: match state.run {
                Some(checkpoint) => Some(checkpoint.to_json()?),
                None => None,
            },
            messages: state.messages.to_vec(),
            summary,
            error: state.error.map(str::to_string),
        };
        self.write(conversation, &contents)
    }

    async fn record_summary(&self, conversation: &str, summary: &Summary) -> Result<()> {
        let mut contents = self.read(conversation)?;
        if let Some(kept) = &contents.summary
            && summary.from < kept.through
        {
            return Err(Error::Store(format!(
                "conversation `{conversation}` already has a summary through {}, so a \
                 summary starting at {} would rewrite it; refused",
                kept.through, summary.from
            )));
        }
        contents.summary = Some(summary.clone());
        self.write(conversation, &contents)
    }
}

/// A conversation id made safe for a file name, without letting two ids collide.
fn file_stem(conversation: &str) -> String {
    conversation
        .chars()
        .map(|character| match character {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' => character,
            _ => '_',
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conversation_id_cannot_escape_the_directory() {
        assert_eq!(file_stem("discord:#1234"), "discord__1234");
        assert_eq!(file_stem("../../etc/passwd"), ".._.._etc_passwd");
    }
}
