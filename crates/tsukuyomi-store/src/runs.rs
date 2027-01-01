//! The loop's [`RunStore`] over the schema: `conversation`, `run` and `entry`.
//!
//! What the pair store kept as two blobs, this keeps as rows. The run in flight is a `run` row
//! whose `open` is its conversation (the schema's unique index makes that "one run in flight
//! per conversation"), its checkpoint still rig's opaque text. The conversation's history is its
//! `entry` rows in `seq` order, each one a message translated by [`crate::transcript`].
//!
//! # One save is one transaction
//!
//! [`RunStore::save`] reads what is stored, decides in Rust what to append, and then sends every
//! write as one [`transaction`]: the run's checkpoint or its end, the new entries, the count and
//! the unread cursor, committed together or not at all. The transaction first checks that what
//! was read is still so — the entry count and the run in flight — and throws if it is not, which
//! writes nothing. That is compare-and-append, the contract rig-memory's stores keep. The
//! transaction runs interactively over the WebSocket session (`transaction.rs`); over
//! HTTP, which has no session, it falls back to one `BEGIN … COMMIT` batch.
//!
//! # Append-only
//!
//! The trait hands over the whole conversation, not a delta. The store appends what is past
//! the rows it has, and **refuses** a list that is shorter than what is stored or whose last
//! stored message differs from the row at the same place: either one is a rewrite of the
//! transcript, and the transcript is append-only. That check is what keeps two writers from
//! quietly overwriting each other once there are two.

use rig_core::completion::Message;
use surrealdb::types::{RecordId, SurrealValue};
use surrealdb::{Connection, Surreal};
use tsukuyomi_core::compact::Summary;
use tsukuyomi_core::{Checkpoint, Error, Result, RunStore, Stored, TurnState};

use crate::model::{Entry, Summary as SummaryRow};
use crate::transaction::{retrying, transaction};
use crate::transcript::{entry_of, message_of};

/// How many conversations one [`TypedRunStore::compaction_candidates`] scan
/// may look at: the floor-passing, stalest first. Bounds the per-tick work
/// independently of how many conversations the store holds; the exact
/// unsummarized filter then takes at most the caller's limit from these.
const CANDIDATE_SCAN: usize = 64;

/// One scanned conversation row: its key, its record, and the entry count
/// the write path maintains — no transcript is read for candidates.
#[derive(Debug, surrealdb::types::SurrealValue)]
struct CandidateRow {
    key: String,
    id: RecordId,
    entry_count: i64,
}

/// A [`RunStore`] over `conversation`, `run` and `entry`.
#[derive(Debug, Clone)]
pub struct TypedRunStore<C: Connection> {
    db: Surreal<C>,
}

impl<C: Connection> TypedRunStore<C> {
    /// A store over an open client, already signed in and pointed at its database.
    pub fn new(db: Surreal<C>) -> Self {
        Self { db }
    }

    /// The client itself, for stores that share this connection (traces
    /// read and write the same database the runs live in).
    pub fn client(&self) -> Surreal<C> {
        self.db.clone()
    }

    /// The conversation row for `key`, created when there is none.
    ///
    /// Outside the save's transaction on purpose: an empty conversation is harmless to keep,
    /// and the unique index on `key` settles two processes creating it at once — the loser's
    /// create fails and it reads the winner's row. Its id is a ULID the store mints
    /// (docs/parity.md, decision 7), since nothing needs it before the write.
    async fn conversation(&self, key: &str) -> Result<RecordId> {
        if let Some(id) = self.find(key).await? {
            return Ok(id);
        }
        let created: Result<Option<RecordId>> = self
            .db
            .query("(CREATE ONLY type::record('conversation', rand::ulid()) SET key = $key RETURN VALUE id)")
            .bind(("key", key.to_string()))
            .await
            .and_then(|mut response| response.take(0))
            .map_err(|error| store("creating the conversation", error));
        match created {
            Ok(Some(id)) => Ok(id),
            // Someone else made it between the look and the create.
            _ => self
                .find(key)
                .await?
                .ok_or_else(|| Error::Store(format!("conversation `{key}` could not be created"))),
        }
    }

    async fn find(&self, key: &str) -> Result<Option<RecordId>> {
        self.db
            .query("SELECT VALUE id FROM conversation WHERE key = $key LIMIT 1")
            .bind(("key", key.to_string()))
            .await
            .and_then(|mut response| response.take::<Option<RecordId>>(0))
            .map_err(|error| store("finding the conversation", error))
    }

    /// The read behind [`RunStore::load`], without the transport retry: one
    /// read-consistent look at the conversation, its open run and its summary.
    async fn load_once(&self, key: &str) -> Result<Stored> {
        let Some(conversation) = self.find(key).await? else {
            return Ok(Stored::default());
        };
        // One read-consistent look, so a process resumes from one save and not half of two.
        let (mut read, (checkpoint, entries, summary)) = transaction(&self.db, |tx| {
            tx.bind("c", conversation);
            Ok((
                tx.run("SELECT VALUE checkpoint FROM run WHERE open = $c LIMIT 1"),
                tx.run("SELECT * FROM entry WHERE conversation = $c ORDER BY seq"),
                tx.run(
                    "SELECT * FROM summary WHERE conversation = $c ORDER BY through_seq DESC LIMIT 1",
                )
            ))
        })
        .await?;
        let checkpoint: Option<Option<String>> = read.take(checkpoint)?;
        let entries: Vec<Entry> = read.take(entries)?;
        let summary_rows: Vec<SummaryRow> = read.take(summary)?;

        let run = checkpoint
            .flatten()
            .map(|json| Checkpoint::from_json(&json))
            .transpose()?;
        let messages = entries.iter().map(message_of).collect::<Result<Vec<_>>>()?;
        let summary = summary_rows.into_iter().next().map(summary_of);
        Ok(Stored {
            run,
            messages,
            summary,
        })
    }

    /// The keys of conversations a background compaction sweep should try:
    /// at most `limit` whose unsummarized tail — `entry_count` past the
    /// latest summary's `through_seq` — is at least `min_unsummarized`
    /// entries, stalest first (`last_entry_at` ascending, so a backlog
    /// drains instead of the newest conversations starving the rest).
    ///
    /// The bound is the point: enumerating and loading every transcript
    /// every tick would re-read whole conversations to usually fold
    /// nothing. So the scan is two cheap steps — SQL keeps only
    /// conversations whose `entry_count` clears the floor (a necessary
    /// condition for the unsummarized count to clear it) and takes at most
    /// [`CANDIDATE_SCAN`] of them, then each scanned row's latest summary
    /// is one indexed lookup and the exact arithmetic happens here. What
    /// the floor cannot see — few entries, each enormous — is still
    /// compacted in turn (the estimate lives inside compaction, not this
    /// listing); this only decides where a silent sweep looks first.
    pub async fn compaction_candidates(
        &self,
        min_unsummarized: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        let mut response = self
            .db
            .query(
                "SELECT key, id, entry_count FROM conversation \
                 WHERE entry_count >= $floor ORDER BY last_entry_at ASC LIMIT $scan",
            )
            .bind(("floor", min_unsummarized))
            .bind(("scan", CANDIDATE_SCAN as i64))
            .await
            .map_err(|error| store("listing compaction candidates", error))?;
        let rows: Vec<CandidateRow> = response
            .take(0)
            .map_err(|error| store("reading compaction candidates", error))?;
        let mut keys = Vec::new();
        for row in rows {
            if keys.len() >= limit {
                break;
            }
            let through: Option<i64> = self
                .db
                .query(
                    "SELECT VALUE through_seq FROM summary WHERE conversation = $c \
                     ORDER BY through_seq DESC LIMIT 1",
                )
                .bind(("c", row.id.clone()))
                .await
                .and_then(|mut response| response.take::<Option<i64>>(0))
                .map_err(|error| store("reading the latest summary", error))?;
            if row.entry_count - through.unwrap_or(0) >= min_unsummarized {
                keys.push(row.key);
            }
        }
        Ok(keys)
    }
}

#[async_trait::async_trait]
impl<C: Connection> RunStore for TypedRunStore<C> {
    async fn load(&self, key: &str) -> Result<Stored> {
        // Only reads: a socket that died under the transaction is worth another
        // look, and the client reconnects on the next attempt.
        retrying(|| self.load_once(key)).await
    }

    async fn save(&self, key: &str, state: TurnState<'_>) -> Result<()> {
        let conversation = self.conversation(key).await?;

        let mut response = self
            .db
            .query("SELECT VALUE entry_count FROM ONLY $c")
            .query("SELECT * FROM entry WHERE conversation = $c ORDER BY seq DESC LIMIT 1")
            .query("SELECT VALUE id FROM run WHERE open = $c LIMIT 1")
            .bind(("c", conversation.clone()))
            .await
            .map_err(|error| store("reading what is stored", error))?;
        let count: Option<i64> = response
            .take(0)
            .map_err(|error| store("reading the entry count", error))?;
        let last: Option<Entry> = response
            .take(1)
            .map_err(|error| store("reading the last entry", error))?;
        let open: Option<RecordId> = response
            .take(2)
            .map_err(|error| store("reading the run in flight", error))?;

        let stored = usize::try_from(count.unwrap_or(0)).unwrap_or(0);
        check_prefix(key, stored, last.as_ref(), state.messages)?;

        // The run the new entries belong to. A new run's key is minted here rather than by the
        // store, because the entries written in the same transaction have to name it.
        let run = match (&state.run, &open) {
            (_, Some(run)) => Some(run.clone()),
            (Some(_), None) => Some(RecordId::new("run", ulid::Ulid::new().to_string())),
            (None, None) => None,
        };
        let total = state.messages.len();
        let entries = state
            .messages
            .iter()
            .enumerate()
            .skip(stored)
            .map(|(seq, message)| entry_of(message, seq as i64, conversation.clone(), run.clone()))
            .collect::<Result<Vec<Entry>>>()?;
        let finished = state.run.is_none();
        let failure = state.error.map(str::to_string);
        let checkpoint = state
            .run
            .map(|checkpoint| checkpoint.to_json())
            .transpose()?;

        transaction(&self.db, |tx| {
            tx.bind("c", conversation)
                .bind("stored", count.unwrap_or(0))
                .bind("open", open.clone())
                .bind("r", run.clone());
            // Compare: what this save was decided on is still what is stored.
            let changed = format!(
                "conversation `{key}` changed while it was being saved, so this save would \
                 rewrite what another wrote; refused"
            );
            tx.ensure(
                "(SELECT VALUE entry_count FROM ONLY $c) = $stored",
                &changed,
            )
            .ensure(
                "(SELECT VALUE id FROM run WHERE open = $c LIMIT 1)[0] = $open",
                &changed,
            );

            // Then append.
            match (checkpoint, open.is_some()) {
                (Some(checkpoint), true) => {
                    tx.bind("checkpoint", checkpoint);
                    tx.run("UPDATE $r SET checkpoint = $checkpoint, updated_at = time::now()");
                }
                (Some(checkpoint), false) => {
                    tx.bind("checkpoint", checkpoint);
                    tx.run("CREATE $r SET conversation = $c, checkpoint = $checkpoint");
                }
                // The end of a turn: the run is done, which clears `open` and so frees the
                // conversation for the next one. Its checkpoint is not needed any more.
                // A failure ends it the same way but says so: state `failed` and the
                // error the model call was refused with, on the row the schema has
                // carried since 0002 — a settled failure a reader can tell from a
                // clean finish, instead of a run left in flight holding the
                // conversation (2026-12-16).
                (None, true) => match failure {
                    Some(error) => {
                        tx.bind("error", error);
                        tx.run(
                            "UPDATE $r SET state = 'failed', checkpoint = NONE, error = $error, \
                             ended_at = time::now(), updated_at = time::now()",
                        );
                    }
                    None => {
                        tx.run(
                            "UPDATE $r SET state = 'done', checkpoint = NONE, \
                             ended_at = time::now(), updated_at = time::now()",
                        );
                    }
                },
                (None, false) => {}
            }
            if !entries.is_empty() {
                tx.bind("entries", entries);
                tx.run("INSERT INTO entry $entries");
            }
            // The count moves with the entries, and the unread cursor moves when a turn ends:
            // the turn has read everything it was saved with.
            if total > stored || finished {
                tx.bind("total", total as i64)
                    .bind("appended", total > stored)
                    .bind("finished", finished);
                tx.run(
                    "UPDATE $c SET entry_count = $total, updated_at = time::now(), \
                     last_entry_at = IF $appended THEN time::now() ELSE last_entry_at END, \
                     read_seq = IF $finished THEN $total ELSE read_seq END",
                );
            }
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(|error| match error {
            Error::Store(message) => Error::Store(format!("saving `{key}`: {message}")),
            other => other,
        })
    }

    /// Record `summary` for `key`, in one transaction guarded by what was read:
    /// the latest summary row is still the latest, the entries it spans are
    /// still there, and no run is in flight across it. A stale writer — one
    /// that planned its span over a summary another writer has since replaced
    /// — is refused and writes nothing.
    async fn record_summary(&self, key: &str, summary: &Summary) -> Result<()> {
        let conversation = self.conversation(key).await?;
        let mut response = self
            .db
            .query(
                "SELECT * FROM summary WHERE conversation = $c ORDER BY through_seq DESC LIMIT 1",
            )
            .query("SELECT VALUE entry_count FROM ONLY $c")
            .bind(("c", conversation.clone()))
            .await
            .map_err(|error| store("reading what is stored", error))?;
        let latest_rows: Vec<SummaryRow> = response
            .take(0)
            .map_err(|error| store("reading the latest summary", error))?;
        let latest = latest_rows.first();
        if let Some(latest) = latest
            && (summary.from as i64) < latest.through_seq
        {
            return Err(Error::Store(format!(
                "conversation `{key}` already has a summary through {}, so a summary \
                 starting at {} would rewrite its span; refused",
                latest.through_seq, summary.from
            )));
        }
        let latest_id: Option<RecordId> = latest.and_then(|row| row.id.clone());
        let count: Option<i64> = response
            .take(1)
            .map_err(|error| store("reading the entry count", error))?;
        let stored = count.unwrap_or(0);
        if (summary.through as i64) > stored {
            return Err(Error::Store(format!(
                "conversation `{key}` has {stored} entries and the summary covers through {}, \
                 so it would summarize entries that are not there; refused",
                summary.through
            )));
        }
        let row = RecordId::new("summary", ulid::Ulid::new().to_string());
        transaction(&self.db, |tx| {
            tx.bind("c", conversation)
                .bind("s", row.clone())
                .bind("latest", latest_id.clone())
                .bind("from", summary.from as i64)
                .bind("through", summary.through as i64)
                .bind("text", summary.text.clone())
                .bind("before", summary.before as i64)
                .bind("after", summary.after as i64);
            let changed = format!(
                "conversation `{key}` changed while its summary was being recorded, so \
                 this summary would fold a span another writer already replaced; refused"
            );
            tx.ensure(
                "(SELECT VALUE id FROM summary WHERE conversation = $c ORDER BY through_seq DESC LIMIT 1)[0] = $latest",
                &changed,
            )
            .ensure(
                "(SELECT VALUE entry_count FROM ONLY $c) >= $through",
                &changed,
            )
            .ensure(
                "(SELECT VALUE id FROM run WHERE open = $c LIMIT 1)[0] = NONE",
                "a turn is in flight for this conversation, so its summary cannot be \
                 recorded across it; refused",
            );
            tx.run(
                "CREATE $s SET conversation = $c, from_seq = $from, through_seq = $through, \
                 text = $text, tokens_before = $before, tokens_after = $after",
            );
            Ok(())
        })
        .await
        .map(|_| ())
        .map_err(|error| match error {
            Error::Store(message) => {
                Error::Store(format!("recording the summary for `{key}`: {message}"))
            }
            other => other,
        })
    }
}

/// The row as the loop's summary.
fn summary_of(row: SummaryRow) -> Summary {
    Summary {
        text: row.text,
        from: usize::try_from(row.from_seq).unwrap_or(0),
        through: usize::try_from(row.through_seq).unwrap_or(0),
        before: u64::try_from(row.tokens_before).unwrap_or(0),
        after: u64::try_from(row.tokens_after).unwrap_or(0),
    }
}

/// Refuse a save that would rewrite the transcript rather than append to it.
fn check_prefix(
    key: &str,
    stored: usize,
    last: Option<&Entry>,
    messages: &[Message],
) -> Result<()> {
    if messages.len() < stored {
        return Err(Error::Store(format!(
            "conversation `{key}` has {stored} entries and the save holds {}: the transcript \
             is append-only, so a shorter history is a rewrite and is refused",
            messages.len()
        )));
    }
    if let Some(last) = last {
        let at = usize::try_from(last.seq).unwrap_or(usize::MAX);
        let same = at + 1 == stored
            && messages
                .get(at)
                .is_some_and(|message| message_of(last).is_ok_and(|kept| &kept == message));
        if !same {
            return Err(Error::Store(format!(
                "conversation `{key}`: the save's message {at} is not the stored entry {at}, so \
                 it would rewrite the transcript; refused"
            )));
        }
    }
    Ok(())
}

fn store(what: &str, error: impl std::fmt::Display) -> Error {
    Error::Store(format!("{what}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use surrealdb::types::Datetime;

    use crate::model::EntryRole;

    fn row(seq: i64, text: &str) -> Entry {
        entry_of(
            &Message::user(text),
            seq,
            RecordId::new("conversation", "c"),
            None,
        )
        .map(|mut entry| {
            entry.at = Datetime::now();
            entry
        })
        .unwrap()
    }

    #[test]
    fn appending_past_what_is_stored_is_allowed() {
        let messages = [Message::user("a"), Message::user("b")];
        assert!(check_prefix("k", 1, Some(&row(0, "a")), &messages).is_ok());
        assert!(check_prefix("k", 0, None, &messages).is_ok());
    }

    #[test]
    fn a_shorter_history_is_a_rewrite() {
        let messages = [Message::user("a")];
        assert!(check_prefix("k", 2, Some(&row(1, "b")), &messages).is_err());
    }

    #[test]
    fn a_changed_message_is_a_rewrite() {
        let messages = [Message::user("a"), Message::user("changed")];
        let error = check_prefix("k", 2, Some(&row(1, "b")), &messages).unwrap_err();
        assert!(error.to_string().contains("rewrite"), "{error}");
        assert_eq!(row(1, "b").role, EntryRole::User);
    }
}
