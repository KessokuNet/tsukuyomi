//! Delta itself, through its CLI: one thread is one context.
//!
//! A Delta thread is the same shape as a Discord channel here — a place with an id, a
//! backlog, and people in it — so this is the Discord platform with a different transport:
//! one child process per direction instead of a gateway.
//!
//! * **Inbound** is `delta thread watch <thread> --source … --external-id …`, whose stdout is
//!   JSONL, one record per thing that happened. A `user_message` is an arrival, and its
//!   `messageId` is the dedupe key.
//! * **Outbound** is `delta thread append <thread> …`, whose stdin takes the same JSONL. One
//!   answer is one *turn*: `state_update` running, the `agent_message`, then `state_update`
//!   idle, appended as one `--acknowledge local` batch whose per-record receipts are checked.
//!
//! Every invocation is `delta --json …` with `DELTA_CLI_INTEGRATION=tsukuyomi` in the
//! environment, the shape Delta's own producer extensions (delta-pi, delta-claude) speak, and
//! startup probes `delta --json thread contract`: this platform speaks recording contract
//! [`RECORDING_CONTRACT`], and a CLI whose `[min, max]` does not contain it is refused by
//! name rather than spoken to wrongly. That is the whole of "proper Delta support" here —
//! tsukuyomi is a recording producer with its own `--source`, not a Pi session, so it records
//! the turn it actually ran instead of replaying a foreign transcript.
//!
//! The two directions do not have the same shape, which is worth knowing before reading the
//! code: what is **appended** is schema 1 (ACP's `sessionUpdate` names, `content` a list of
//! blocks), and what is **watched** is the thread's event stream (`item` with `content.text`),
//! which is why the parser and the writer look nothing alike.
//!
//! # The sequence is the thread's, not ours
//!
//! Schema 1 numbers records from 1 with no gaps, so the number cannot be invented here: before
//! each append this asks `delta thread status` for `producer.next_sequence` and uses exactly
//! that. A restart is safe for the same reason — the thread records how far it got, not this
//! process.
//!
//! # Keeping the thread's worktrees mounted
//!
//! Answering in a thread and editing its checkouts are different needs, so a
//!  thread gets
//! two children: `watch` for the conversation and `mount` for the files. `delta
//!  thread
//! mount --owner tsukuyomi:<thread>` keeps the thread's worktrees mounted while
//!  it is
//! connected; the app follows the attachments and removes temporary checkouts
//!  only after
//! the *last* connection ends and their uploads are confirmed — if an upload
//! fails, the
//! checkouts stay for an explicit remount, never silently deleted. This
//! platform is that
//! holder on purpose:
//!
//! * one `mount` task per thread, beside its `watch`;
//! * if the mount child exits while the platform runs, it is rejoined after a
//!  backoff
//!  (1s, 2s, 4s, … capped at 60s), and every failure is logged by thread —
//!   never silent, never a guess about the files;
//! * ending the mount is a deliberate shutdown only: the mount is started
//!  with `--keep-checkouts`, and at shutdown the platform ends it and asks
//!  Delta to release this owner (`thread release-checkouts --owner …`) so
//!  uploads can confirm. A crash of this process also ends it (children are
//!  `kill_on_drop`), and a lost connection is a rejoin, not a release — the
//!  checkouts stay put either way.
//!
//! Health is read, not inferred from the child: `delta thread status` carries
//! `worktrees.items[].checkouts[]` (state, directory, active), and the mount
//!  task logs
//! those on join and on every change. A checkout present is the health; a child
//!  merely
//! alive is not.
//!
//! # What this never does
//!
//! A `user_message` is drawn as the thread's owner, so this only ever appends
//! `agent_message`. And a thread is created elsewhere, with its owner's organization and
//! visibility, because who may read a thread is not a bot's decision: `[delta] thread` names
//! one that exists.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tsukuyomi_store::SurrealRunStore;

use super::{Error, Platform, Stop, incoming_text, stopped};
use crate::wire::Wire;

/// The producer name Delta records this agent under.
pub const SOURCE: &str = "tsukuyomi";

/// The recording contract this platform speaks (delta-pi's `RECORDING_CONTRACT`):
/// `delta --json thread contract` answers `{min, max}` and 17 must lie inside it.
pub const RECORDING_CONTRACT: u64 = 17;

/// Delta's per-record hard limit is 16 MiB; stay comfortably under it, as the
/// producer extensions do, by truncating an oversized answer instead of
/// handing append a record it must refuse whole.
const MAX_RECORD_BYTES: usize = 15 * 1024 * 1024;
const OVERSIZED_NOTICE: &str = "\n\n[Truncated: exceeds Delta's per-record size limit]";

/// One Delta thread this agent answers in.
///
/// A thread is the unit of work, not the process: each is its own `place` row, its own
/// `contextId` (`delta:<thread>`), its own watch, and its own turn at a time. Several run
/// beside each other for the same reason two chats do.
#[derive(Debug, Clone)]
pub struct DeltaThread {
    /// The thread's id, as `delta thread …` takes it.
    thread: String,
    /// What the transcript attributes this agent's records to, when it is not [`SOURCE`].
    producer: String,
}

impl DeltaThread {
    /// The thread `thread`, recorded as `producer`.
    pub fn new(thread: impl Into<String>, producer: impl Into<String>) -> Self {
        Self {
            thread: thread.into(),
            producer: producer.into(),
        }
    }

    /// The thread's id.
    pub fn thread(&self) -> &str {
        &self.thread
    }

    /// One `delta --json …` invocation, marked as this integration in the
    /// environment — the two habits every Delta producer extension shares,
    /// and the ones that keep a human-readable progress line or a
    /// pretty-printed error from being mistaken for the answer.
    fn delta_command(args: &[&str]) -> Command {
        let mut command = Command::new("delta");
        command
            .arg("--json")
            .args(args)
            .env("DELTA_CLI_INTEGRATION", SOURCE);
        command
    }

    /// `delta …`, answered by the last JSON object on its stdout.
    async fn cli(args: &[&str]) -> Result<Value, Error> {
        let output = Self::delta_command(args)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| format!("`delta` cannot be run: {error}"))?;
        if !output.status.success() {
            let said = String::from_utf8_lossy(&output.stderr);
            return Err(format!("delta {}: {}", args.join(" "), said.trim()).into());
        }
        let text = String::from_utf8_lossy(&output.stdout);
        last_json_object(&text).ok_or_else(|| {
            format!(
                "delta {}: no JSON answer in: {}",
                args.join(" "),
                text.trim()
            )
            .into()
        })
    }

    /// Refuse a CLI that does not speak [`RECORDING_CONTRACT`], by name.
    async fn check_contract() -> Result<(), Error> {
        let contract = Self::cli(&["thread", "contract"]).await?;
        check_contract_of(&contract)
    }

    /// The owner this process mounts worktrees under: one per thread, so a
    /// second holder is visible as a second owner, not a shared surprise.
    fn mount_owner(&self) -> String {
        format!("{SOURCE}:{}", self.thread)
    }

    /// The checkouts `status` reports for this thread, as (directory, state,
    /// active) — the health a mount is judged by. A child merely alive is not
    /// health; a checkout present and attached is.
    async fn checkouts(&self) -> Result<Vec<(String, String, bool)>, Error> {
        let thread = self.thread.as_str();
        let status = Self::cli(&[
            "thread",
            "status",
            thread,
            "--source",
            SOURCE,
            "--external-id",
            thread,
        ])
        .await?;
        Ok(checkouts_of(&status))
    }

    /// The sequence this thread's next record takes.
    async fn next_sequence(&self) -> Result<u64, Error> {
        let thread = self.thread.as_str();
        let status = Self::cli(&[
            "thread",
            "status",
            thread,
            "--source",
            SOURCE,
            "--external-id",
            thread,
        ])
        .await?;
        status["producer"]["next_sequence"]
            .as_u64()
            .ok_or_else(|| format!("delta thread status said no next_sequence: {status}").into())
    }

    /// Append one answer to `thread` as one turn, numbered as the thread
    /// says, and answer its id.
    ///
    /// A turn is three records — `state_update` running, the `agent_message`,
    /// `state_update` idle — all carrying the running record's sequence as
    /// `turnSequence`, sent in one `--acknowledge local` batch. Unscoped
    /// output is fenced once the thread has any live turn, which is exactly
    /// how the old single-record append would silently stop landing. Every
    /// receipt is checked (`appended`, this thread, this sequence, a
    /// `next_sequence` past it); a `fenced` disposition is an error the
    /// caller logs, not a success it assumes.
    async fn append(&self, message_id: &str, text: &str) -> Result<String, Error> {
        let thread = self.thread.clone();
        Self::check_contract().await?;
        let next = self.next_sequence().await?;
        let records = turn_records(next, message_id, text);
        let stdin: String = records.iter().map(|r| format!("{r}\n")).collect();
        let mut child = Self::delta_command(&[
            "thread",
            "append",
            &thread,
            "--source",
            SOURCE,
            "--external-id",
            &thread,
            "--producer-name",
            &self.producer,
            "--acknowledge",
            "local",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("`delta` cannot be run: {error}"))?;
        if let Some(mut pipe) = child.stdin.take() {
            pipe.write_all(stdin.as_bytes()).await?;
            // Dropping it is the end of the records: `append` reads until its input closes.
        }
        let output = child.wait_with_output().await;
        let output = match output {
            Ok(output) => output,
            Err(error) => return Err(format!("`delta` cannot be run: {error}").into()),
        };
        let said = String::from_utf8_lossy(&output.stdout).into_owned();
        check_append_receipts(&said, &thread, &records)?;
        if !output.status.success() {
            let err = String::from_utf8_lossy(&output.stderr);
            return Err(format!("delta thread append: {}", err.trim()).into());
        }
        Ok(message_id.to_string())
    }
}

/// The last complete JSON object in `delta --json` output: progress lines
/// (`delta: synchronizing thread: …`) may precede the answer, and a
/// pretty-printed answer spans lines, so neither whole-output parsing nor
/// first-line parsing is reliable — the extensions scan for the object.
fn last_json_object(text: &str) -> Option<Value> {
    serde_json::from_str(text)
        .ok()
        .filter(|v: &Value| v.is_object())
        .or_else(|| {
            text.lines().rev().find_map(|line| {
                serde_json::from_str::<Value>(line.trim())
                    .ok()
                    .filter(|v| v.is_object())
            })
        })
}

/// Whether `contract` (one `delta --json thread contract` answer) covers
/// [`RECORDING_CONTRACT`]; the error names both versions when it does not.
fn check_contract_of(contract: &Value) -> Result<(), Error> {
    let (min, max) = (contract["min"].as_u64(), contract["max"].as_u64());
    match (min, max) {
        (Some(min), Some(max)) if min <= RECORDING_CONTRACT && RECORDING_CONTRACT <= max => Ok(()),
        (Some(min), Some(max)) => Err(format!(
            "this Delta CLI speaks recording contracts {min}..={max}, tsukuyomi speaks {RECORDING_CONTRACT}: update Delta or tsukuyomi"
        )
        .into()),
        _ => Err(format!("delta thread contract said no min/max: {contract}").into()),
    }
}

/// One `agent_message` update: schema 1's content is a list of blocks, as ACP spells it.
fn agent_message(message_id: &str, text: &str) -> Value {
    json!({
        "sessionUpdate": "agent_message",
        "messageId": message_id,
        "content": [{ "type": "text", "text": text }],
    })
}

/// The three records of one answer as a turn starting at `next`: running
/// (its own sequence is the `turnSequence` every record of the turn
/// carries), the message — stamped with Delta's external-agent meta, as the
/// producer extensions stamp theirs — and idle with its stop reason. An
/// answer too large for one record is truncated, never refused whole.
fn turn_records(next: u64, message_id: &str, text: &str) -> Vec<Value> {
    let mut update = agent_message(message_id, text);
    let records = |update_now: Value| json!({ "schemaVersion": 1, "sequence": next, "turnSequence": next, "update": update_now });
    if records(update.clone()).to_string().len() > MAX_RECORD_BYTES {
        update = agent_message(message_id, &truncate_to_fit(message_id, text));
    }
    if let Some(object) = update.as_object_mut() {
        object.insert(
            "_meta".to_string(),
            json!({ "delta": {
                "work_origin": "external_agent",
                "interaction_surface": "cli",
                "activity_kind": "agent_message",
            } }),
        );
    }
    vec![
        records(json!({ "sessionUpdate": "state_update", "state": "running" })),
        json!({
            "schemaVersion": 1,
            "sequence": next + 1,
            "turnSequence": next,
            "update": update,
        }),
        json!({
            "schemaVersion": 1,
            "sequence": next + 2,
            "turnSequence": next,
            "update": { "sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn" },
        }),
    ]
}

/// The longest prefix of `text` (plus [`OVERSIZED_NOTICE`]) whose whole
/// `agent_message` record starting at sequence 0 fits one record — the
/// sequence only widens the envelope by a digit or two of headroom.
fn truncate_to_fit(message_id: &str, text: &str) -> String {
    let fits = |candidate: &str| turn_records_len(message_id, candidate) <= MAX_RECORD_BYTES;
    let (mut lo, mut hi) = (0usize, text.len());
    let mut best = String::new();
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let mut end = mid.min(text.len());
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        let candidate = format!("{}{OVERSIZED_NOTICE}", &text[..end]);
        if fits(&candidate) {
            best = candidate;
            lo = mid + 1;
        } else if mid == 0 {
            break;
        } else {
            hi = mid - 1;
        }
    }
    best
}

fn turn_records_len(message_id: &str, text: &str) -> usize {
    // The message record is the only one that can approach the limit.
    json!({ "schemaVersion": 1, "sequence": 0u64, "turnSequence": 0u64, "update": agent_message(message_id, text) })
        .to_string()
        .len()
}

/// Check one `thread append --acknowledge local` answer against the records
/// sent: one `appended` receipt per record, in order, no error envelope, no
/// fenced turn. `duplicate` (a retry of a record that already landed) is a
/// success; anything else the CLI exits 0 over is still refused here.
fn check_append_receipts(stdout: &str, thread: &str, records: &[Value]) -> Result<(), Error> {
    let mut acknowledged = 0usize;
    for line in stdout.lines() {
        let Ok(value) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if let Some(error) = value["error"].as_object() {
            return Err(format!(
                "delta thread append: {}",
                error["message"].as_str().unwrap_or("Delta CLI error")
            )
            .into());
        }
        let Some(expected) = records.get(acknowledged) else {
            continue;
        };
        let sequence = expected["sequence"].as_u64().unwrap_or_default();
        let turn = expected["turnSequence"].as_u64();
        let valid = value["operation"] == "appended"
            && value["thread_id"] == thread
            && value["sequence"] == sequence
            && value["next_sequence"]
                .as_u64()
                .is_some_and(|n| n > sequence)
            && value["turn_sequence"].as_u64() == turn
            && matches!(
                value["disposition"].as_str(),
                Some("recorded" | "duplicate" | "fenced")
            );
        if !valid {
            return Err(format!(
                "delta thread append: unexpected receipt for sequence {sequence}: {value}"
            )
            .into());
        }
        if value["disposition"] == "fenced" {
            return Err(
                format!("delta thread append: turn at sequence {sequence} was fenced").into(),
            );
        }
        acknowledged += 1;
    }
    if acknowledged != records.len() {
        return Err(format!(
            "delta thread append: {acknowledged} of {} records acknowledged: {stdout}",
            records.len()
        )
        .into());
    }
    Ok(())
}

/// The checkouts in one `status` answer: each worktree's checkouts as
/// (directory, state, active). Anything the status does not carry is simply
/// absent — no checkout list is not a guess at one.
fn checkouts_of(status: &Value) -> Vec<(String, String, bool)> {
    let mut out = Vec::new();
    if let Some(items) = status["worktrees"]["items"].as_array() {
        for item in items {
            if let Some(checkouts) = item["checkouts"].as_array() {
                for checkout in checkouts {
                    out.push((
                        checkout["directory"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string(),
                        checkout["state"].as_str().unwrap_or_default().to_string(),
                        checkout["active"].as_bool().unwrap_or(false),
                    ));
                }
            }
        }
    }
    out
}

/// A fresh id for a message this agent writes.
fn message_id() -> String {
    crate::id().to_string()
}

/// What a turn is owed: the message's id, what it says, and who said it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Wake {
    id: String,
    text: String,
    author: Option<String>,
}

/// The state of one `watch` stream.
///
/// `watch` sends a `ready` line, then the thread's existing items, then `live`, then what
/// happens from then on. **Only live is a wake**: the history is what the thread already said,
/// and answering it on every start would make each restart answer the same backlog again.
///
/// A message is one `item`. `item.append` adds text to an id this stream has already seen,
/// which is how a message still being written arrives: the first piece wakes the turn, the
/// rest extends the copy on record. An append to an id never seen is skipped — there is nothing
/// to wake with yet — and an item seen before is the same message, not a second turn.
#[derive(Debug, Default)]
struct Watched {
    /// Whether the replay is over and the thread is live.
    live: bool,
    /// What each message said so far, by id.
    seen: HashMap<String, String>,
    /// A turn sequence of *this* producer's that Delta superseded, drained
    /// by the watch loop so it is logged once, not on every later line.
    superseded: Option<u64>,
}

impl Watched {
    /// Read one line, answering the turn it owes when it owes one.
    fn feed(&mut self, line: &str) -> Option<Wake> {
        let event: Value = serde_json::from_str(line).ok()?;
        match event["type"].as_str()? {
            "ready" => {
                self.live = false;
                if event["producer"]["turn"]["status"] == "superseded" {
                    self.superseded = event["producer"]["turn"]["sequence"].as_u64();
                }
                None
            }
            "live" => {
                self.live = true;
                None
            }
            "item" => self.item(&event["item"]),
            "item.append" => {
                let id = event["id"].as_str()?;
                let more = event["text"].as_str()?;
                self.seen
                    .entry(id.to_string())
                    .and_modify(|text| text.push_str(more))
                    .or_default();
                None
            }
            "remove" => {
                if let Some(id) = event["id"].as_str() {
                    self.seen.remove(id);
                }
                None
            }
            // Our own claim on a turn, as `ready.producer.turn` and
            // `producer.turn` carry it: `superseded` is the one state a turn
            // must not miss — the extensions abort the local turn on it.
            "producer.turn" => {
                if event["status"] == "superseded" {
                    self.superseded = event["sequence"].as_u64();
                }
                None
            }
            // `turn`, `presence`, `worktrees`, `children`: the thread's state,
            // which a turn is not waiting on.
            _ => None,
        }
    }

    fn take_superseded(&mut self) -> Option<u64> {
        self.superseded.take()
    }

    /// One item of the stream: a message wakes the turn only if it is live, new, said by a
    /// person, and says something.
    fn item(&mut self, item: &Value) -> Option<Wake> {
        let id = item["id"].as_str()?.to_string();
        let kind = item["kind"].as_str().unwrap_or_default();
        let text = item["content"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let author = item["author"]["name"]
            .as_str()
            .or_else(|| item["author"]["actor_id"].as_str())
            .or_else(|| item["author"]["user_id"].as_str())
            .map(str::to_string);
        let person = kind == "user_message";
        let heard = self.seen.insert(id.clone(), text.clone()).is_none();
        if !self.live || !person || !heard || text.trim().is_empty() {
            return None;
        }
        Some(Wake { id, text, author })
    }
}

impl DeltaThread {
    /// Keep this thread's worktrees mounted until `stop`, rejoining after
    /// failures — never silently, and never by deleting a checkout.
    ///
    /// One `delta --json thread mount --owner <owner> --keep-checkouts` child holds the mount while
    /// it is connected. If it exits while the platform runs, that is a lost
    /// connection, not a release: the checkouts stay where they are and the
    /// mount rejoins after a backoff (1s doubling to a 60s cap), each failure
    /// logged by thread. The only deliberate end is `stop`: the child is
    /// ended then, so the app can confirm uploads before removing temporary
    /// checkouts; if an upload fails they remain for an explicit remount.
    ///
    /// Health is the checkouts `status` reports, logged on every join and
    /// whenever the set changes — a live child alone proves nothing.
    async fn mount(self, mut stop: Stop) -> Result<(), Error> {
        let owner = self.mount_owner();
        let mut backoff = Duration::from_secs(1);
        let mut last_checkouts: Option<Vec<(String, String, bool)>> = None;
        loop {
            let spawned = Instant::now();
            let mut child = match Self::delta_command(&[
                "thread",
                "mount",
                &self.thread,
                "--owner",
                &owner,
                "--keep-checkouts",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            {
                Ok(child) => child,
                Err(error) => {
                    tracing::warn!(%error, thread = %self.thread, owner = %owner, backoff = ?backoff, "a Delta mount could not start; rejoining after a backoff");
                    tokio::select! {
                        () = stopped(&mut stop) => return Ok(()),
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                    continue;
                }
            };
            // Join health: what status says is actually mounted now.
            match self.checkouts().await {
                Ok(checkouts) => {
                    if last_checkouts.as_ref() != Some(&checkouts) {
                        tracing::info!(thread = %self.thread, owner = %owner, checkouts = ?checkouts, "Delta worktrees mounted");
                        last_checkouts = Some(checkouts);
                    }
                    backoff = Duration::from_secs(1);
                }
                Err(error) => {
                    tracing::warn!(%error, thread = %self.thread, owner = %owner, "mount joined but checkout health could not be read");
                }
            }
            tokio::select! {
                () = stopped(&mut stop) => {
                    // Deliberate shutdown: ending the connection lets the app
                    // confirm uploads before any temporary checkout is removed,
                    // and this owner then releases its checkouts the way the
                    // producer extensions do — a kill alone leaves the owner
                    // registered on the thread.
                    let _ = child.kill().await;
                    match Self::cli(&["thread", "release-checkouts", &self.thread, "--owner", &owner]).await {
                        Ok(_) => tracing::info!(thread = %self.thread, owner = %owner, "Delta mount released at shutdown"),
                        Err(error) => tracing::warn!(%error, thread = %self.thread, owner = %owner, "Delta checkouts could not be released at shutdown; they stay for an explicit remount"),
                    }
                    return Ok(());
                }
                exited = child.wait() => {
                    match exited {
                        Ok(status) => tracing::warn!(thread = %self.thread, owner = %owner, %status, backoff = ?backoff, "a Delta mount ended; rejoining after a backoff"),
                        Err(error) => tracing::warn!(%error, thread = %self.thread, owner = %owner, backoff = ?backoff, "a Delta mount could not be waited on; rejoining after a backoff"),
                    }
                }
            }
            if spawned.elapsed() >= Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            // A lost connection is a rejoin, not a release: log what the
            // checkouts look like now, then wait out the backoff.
            if let Ok(checkouts) = self.checkouts().await
                && last_checkouts.as_ref() != Some(&checkouts)
            {
                tracing::warn!(thread = %self.thread, owner = %owner, checkouts = ?checkouts, "Delta checkouts changed while the mount was down");
                last_checkouts = Some(checkouts);
            }
            tokio::select! {
                () = stopped(&mut stop) => return Ok(()),
                () = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    }

    /// Watch this thread and answer what is said in it, until `stop` turns `true`.
    ///
    /// Consuming, so one task can own it: one task per thread is what keeps a slow turn in one
    /// thread from holding up another.
    async fn watch(self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        Self::check_contract().await?;
        let next = self.next_sequence().await?;
        tracing::info!(thread = %self.thread, next_sequence = next, "watching a Delta thread");

        let mut watching = Self::delta_command(&[
            "thread",
            "watch",
            &self.thread,
            "--source",
            SOURCE,
            "--external-id",
            &self.thread,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        // A watch that ends — stop, or a task dropped mid-turn — must not leave the CLI
        // running behind us.
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| format!("`delta` cannot be run: {error}"))?;
        let stdout = watching
            .stdout
            .take()
            .ok_or("delta thread watch has no stdout")?;
        let mut lines = BufReader::new(stdout).lines();
        let mut watched = Watched::default();

        loop {
            let line = tokio::select! {
                () = stopped(&mut stop) => break,
                line = lines.next_line() => line?,
            };
            let Some(line) = line else { break };
            let Some(wake) = watched.feed(&line) else {
                if let Some(sequence) = watched.take_superseded() {
                    // Another turn took this producer's place in the thread;
                    // the extensions abort the local turn here. Tsukuyomi's
                    // turn is already awaited by then, so all that is honest
                    // is to say so where it can be seen.
                    tracing::warn!(thread = %self.thread, turn_sequence = sequence, "this producer's Delta turn was superseded");
                }
                continue;
            };
            let from = wake
                .author
                .map(|author| format!("delta:@{author}"))
                .unwrap_or_else(|| "delta:someone".to_string());
            let sent = incoming_text(&from, &wake.text);
            let answer = match wire.deliver(&self.thread, sent).await {
                Ok(answer) => answer,
                Err(error) => {
                    tracing::error!(%error, thread = %self.thread, "a Delta message was not answered");
                    continue;
                }
            };
            // Silence is an answer here too: nothing to say — empty, or
            // exactly `NO_REPLY` — writes no record.
            let said = answer.text().unwrap_or_default();
            if crate::channels::says_nothing(said) {
                continue;
            }
            if let Err(error) = self.append(&answer.message_id, said).await {
                tracing::error!(%error, thread = %self.thread, "an answer could not be appended");
            }
        }

        let _ = watching.kill().await;
        Ok(())
    }
}

/// The Delta platform: every thread this bot answers in, each with a watch of its own.
///
/// The threads come from `place` rows rather than from configuration, because a place is how a
/// bot is invited somewhere and an agent may invite itself: [`Platform::call`] writes the row
/// and starts the watch, so a thread the agent opened begins answering without a restart.
pub struct DeltaPlatform {
    /// Where places are recorded.
    store: Arc<SurrealRunStore>,
    /// The threads this platform started with, read from `place`.
    threads: Vec<DeltaThread>,
    /// The door a new thread comes in through while the platform runs.
    starting: Mutex<Option<mpsc::UnboundedSender<DeltaThread>>>,
}

impl DeltaPlatform {
    /// A platform for `threads`, whose places live in `store`.
    pub fn new(
        store: Arc<SurrealRunStore>,
        threads: impl IntoIterator<Item = DeltaThread>,
    ) -> Self {
        Self {
            store,
            threads: threads.into_iter().collect(),
            starting: Mutex::new(None),
        }
    }

    /// The name this agent's records carry: the first thread's producer, or [`SOURCE`].
    fn producer(&self) -> String {
        self.threads
            .first()
            .map(|known| known.producer.clone())
            .unwrap_or_else(|| SOURCE.to_string())
    }

    /// The threads it answers in.
    pub fn threads(&self) -> &[DeltaThread] {
        &self.threads
    }
}

#[async_trait]
impl Platform for DeltaPlatform {
    fn name(&self) -> &'static str {
        "delta"
    }

    async fn run(&self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        // The door a thread added while this runs comes through: `call` sends one here, and it
        // is watched without waiting for the next start.
        let (start, mut starting) = mpsc::unbounded_channel();
        *self
            .starting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(start);
        if self.threads.is_empty() {
            tracing::info!("no Delta place to answer in yet; waiting for one");
        }
        let mut watching = JoinSet::new();
        for thread in &self.threads {
            watching.spawn(thread.clone().watch(Arc::clone(&wire), stop.clone()));
            watching.spawn(thread.clone().mount(stop.clone()));
        }
        loop {
            tokio::select! {
                () = stopped(&mut stop) => break,
                Some(thread) = starting.recv() => {
                    tracing::info!(thread = %thread.thread(), "answering in a Delta thread now");
                    watching.spawn(thread.clone().watch(Arc::clone(&wire), stop.clone()));
                    watching.spawn(thread.mount(stop.clone()));
                }
                ended = watching.join_next() => match ended {
                    None => break,
                    Some(Err(error)) => tracing::warn!(%error, "a Delta watch task ended badly"),
                    Some(Ok(Err(error))) => tracing::error!(%error, "a Delta watch ended"),
                    Some(Ok(Ok(()))) => {}
                },
            }
        }
        watching.shutdown().await;
        Ok(())
    }

    /// Say `text` in the thread `to` names — the one exception to answering only where told,
    /// for an agent with something to say somewhere it was already invited.
    async fn send(&self, to: &str, text: &str) -> Result<String, Error> {
        let id = message_id();
        DeltaThread::new(to, self.producer())
            .append(&id, text)
            .await?;
        Ok(id)
    }

    /// Delta's own verbs, for the agent that decides where it answers.
    ///
    /// * `watch`, with `{"thread": "…"}`, records the place and starts answering there now.
    /// * `forget`, with `{"thread": "…"}`, drops the place, so the next start does not watch it.
    ///
    /// Nothing else: the point is that a thread is chosen at the agent's own initiative, not
    /// that the CLI is re-exported through a tool.
    async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        let thread = params["thread"]
            .as_str()
            .ok_or("delta's calls take `{\"thread\": \"<thread id>\"}`")?
            .to_string();
        let address = format!("delta:{thread}");
        match method {
            "watch" => {
                self.store.visit(&address, "delta", "thread").await?;
                let watching = DeltaThread::new(&thread, self.producer());
                let live = self
                    .starting
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .as_ref()
                    .is_some_and(|start| start.send(watching).is_ok());
                Ok(json!({ "answering_in": address, "live": live }))
            }
            "forget" => {
                self.store.forget(&address).await?;
                Ok(json!({ "forgotten": address }))
            }
            other => Err(format!("delta's methods are `watch` and `forget`, not `{other}`").into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One `item` line, as `watch` writes it.
    fn item(id: &str, kind: &str, text: &str) -> String {
        json!({
            "type": "item",
            "item": {
                "id": id,
                "kind": kind,
                "author": { "name": "cappy" },
                "content": { "text": text },
            }
        })
        .to_string()
    }

    #[test]
    fn only_live_user_messages_wake_and_the_backlog_is_not_answered() {
        let mut watched = Watched::default();
        assert_eq!(watched.feed(r#"{"type":"ready"}"#), None);
        // The thread's own history: readable, never a turn.
        assert_eq!(
            watched.feed(&item("m1", "user_message", "an old question")),
            None
        );
        assert_eq!(watched.feed(r#"{"type":"live"}"#), None);
        assert_eq!(
            watched.feed(&item("m2", "user_message", "hello")),
            Some(Wake {
                id: "m2".into(),
                text: "hello".into(),
                author: Some("cappy".into()),
            })
        );
    }

    #[test]
    fn our_own_words_and_the_rest_of_the_stream_are_not_arrivals() {
        let mut watched = Watched {
            live: true,
            ..Watched::default()
        };
        assert_eq!(watched.feed(&item("a1", "agent_message", "answered")), None);
        assert_eq!(watched.feed(&item("a2", "agent_thought", "thinking")), None);
        assert_eq!(watched.feed(&item("t1", "tool_call", "bash")), None);
        assert_eq!(watched.feed(r#"{"type":"turn","state":"running"}"#), None);
        assert_eq!(watched.feed(r#"{"type":"presence","users":[]}"#), None);
        assert_eq!(
            watched.feed("not json"),
            None,
            "a line to skip, not to stop on"
        );
    }

    #[test]
    fn a_message_that_streams_in_pieces_wakes_once() {
        let mut watched = Watched {
            live: true,
            ..Watched::default()
        };
        assert!(watched.feed(&item("m1", "user_message", "hel")).is_some());
        // The rest extends the copy on record, and wakes nothing.
        assert_eq!(
            watched.feed(r#"{"type":"item.append","id":"m1","text":"lo"}"#),
            None
        );
        assert_eq!(watched.seen.get("m1").map(String::as_str), Some("hello"));
        // The same item again is the same message, not a second turn.
        assert_eq!(watched.feed(&item("m1", "user_message", "hello")), None);
    }

    /// A platform over a store that is configured but never contacted: these tests do not
    /// reach a database, and building the client does not connect.
    fn platform_over(threads: impl IntoIterator<Item = DeltaThread>) -> DeltaPlatform {
        let store = Arc::new(SurrealRunStore::new(tsukuyomi_store::SurrealConfig {
            url: "http://127.0.0.1:8000".to_string(),
            namespace: "test".to_string(),
            database: "test".to_string(),
            auth: tsukuyomi_store::Auth::from_secret("root:root"),
        }));
        DeltaPlatform::new(store, threads)
    }

    #[test]
    fn the_platform_knows_the_threads_it_answers_in() {
        let platform = platform_over([
            DeltaThread::new("t1", SOURCE),
            DeltaThread::new("t2", "another"),
        ]);
        let threads: Vec<&str> = platform.threads().iter().map(DeltaThread::thread).collect();
        assert_eq!(threads, ["t1", "t2"]);
        // No places means an idle platform, not an error: a bot with nothing to answer in is
        // a legitimate start, the way a checkout with no model is.
        assert!(
            platform_over(std::iter::empty::<DeltaThread>())
                .threads()
                .is_empty()
        );
    }

    #[test]
    fn the_mount_owner_names_the_thread() {
        let thread = DeltaThread::new("t1", SOURCE);
        assert_eq!(thread.mount_owner(), "tsukuyomi:t1");
    }

    #[test]
    fn checkouts_are_read_from_status_not_invented() {
        // The live shape (delta thread status --json), trimmed to what is read.
        let status = json!({
            "worktrees": {
                "status": "available",
                "items": [
                    { "reference": "r1", "checkouts": [
                        { "directory": "/wt/a", "state": "attached", "active": true },
                    ]},
                    { "reference": "r2", "checkouts": [
                        { "directory": "/wt/b", "state": "detached", "active": false },
                    ]},
                ],
            },
        });
        assert_eq!(
            checkouts_of(&status),
            vec![
                ("/wt/a".to_string(), "attached".to_string(), true),
                ("/wt/b".to_string(), "detached".to_string(), false),
            ]
        );
        // No worktrees carried is an empty health read, not an error or a guess.
        assert!(checkouts_of(&json!({})).is_empty());
        assert!(checkouts_of(&json!({"worktrees": {"status": "available"}})).is_empty());
    }

    #[test]
    fn a_turn_is_running_message_idle_all_under_one_turn_sequence() {
        let records = turn_records(7, "a1", "the answer");
        assert_eq!(records.len(), 3);
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record["schemaVersion"], 1);
            assert_eq!(record["sequence"], 7 + i as u64);
            assert_eq!(
                record["turnSequence"], 7,
                "every record of the turn carries the running sequence"
            );
        }
        assert_eq!(records[0]["update"]["sessionUpdate"], "state_update");
        assert_eq!(records[0]["update"]["state"], "running");
        let message = &records[1]["update"];
        assert_eq!(message["sessionUpdate"], "agent_message");
        assert_eq!(message["_meta"]["delta"]["work_origin"], "external_agent");
        assert_eq!(message["_meta"]["delta"]["activity_kind"], "agent_message");
        assert_eq!(records[2]["update"]["state"], "idle");
        assert_eq!(records[2]["update"]["stopReason"], "end_turn");
    }

    #[test]
    fn contracts_covering_17_pass_and_others_are_refused_by_name() {
        // The live shape (delta --json thread contract on 0.33.0).
        assert!(
            check_contract_of(&json!({ "operation": "contract", "min": 8, "max": 17 })).is_ok()
        );
        assert!(
            check_contract_of(&json!({ "min": 1, "max": 16 })).is_err(),
            "too old"
        );
        assert!(
            check_contract_of(&json!({ "min": 18, "max": 20 })).is_err(),
            "too new"
        );
        assert!(
            check_contract_of(&json!({})).is_err(),
            "no min/max is not a guess"
        );
    }

    #[test]
    fn append_receipts_are_checked_record_by_record() {
        let records = turn_records(7, "a1", "hi");
        let receipt = |sequence: u64, disposition: &str| {
            json!({
                "operation": "appended", "thread_id": "t1", "sequence": sequence,
                "next_sequence": sequence + 1, "turn_sequence": 7, "disposition": disposition,
            })
            .to_string()
        };
        let good = [
            receipt(7, "recorded"),
            receipt(8, "duplicate"),
            receipt(9, "recorded"),
        ]
        .join("\n");
        assert!(
            check_append_receipts(&good, "t1", &records).is_ok(),
            "a duplicate retry is landed"
        );
        // Short, fenced, wrong-thread and error-envelope answers all fail.
        assert!(check_append_receipts(&receipt(7, "recorded"), "t1", &records).is_err());
        let fenced = [
            receipt(7, "recorded"),
            receipt(8, "fenced"),
            receipt(9, "recorded"),
        ]
        .join("\n");
        assert!(check_append_receipts(&fenced, "t1", &records).is_err());
        assert!(check_append_receipts(&good, "other", &records).is_err());
        assert!(check_append_receipts(r#"{"error":{"message":"nope"}}"#, "t1", &records).is_err());
        assert!(check_append_receipts("", "t1", &records).is_err());
        // A progress line before the receipts is not a receipt.
        let noisy = format!("delta: synchronizing thread: t1\n{good}");
        assert!(check_append_receipts(&noisy, "t1", &records).is_ok());
    }

    #[test]
    fn a_superseded_own_turn_is_noted_once() {
        let mut watched = Watched {
            live: true,
            ..Watched::default()
        };
        assert_eq!(
            watched.feed(r#"{"type":"producer.turn","status":"superseded","sequence":7}"#),
            None
        );
        assert_eq!(watched.take_superseded(), Some(7));
        assert_eq!(watched.take_superseded(), None);
        // A running claim is not a supersession.
        assert_eq!(
            watched.feed(r#"{"type":"producer.turn","status":"running","sequence":8}"#),
            None
        );
        assert_eq!(watched.take_superseded(), None);
    }

    #[test]
    fn the_last_json_object_is_the_answer_behind_progress_lines() {
        assert_eq!(last_json_object(r#"{"a":1}"#).unwrap()["a"], 1);
        let noisy = "delta: synchronizing thread: t1\n{\"next_sequence\": 4}";
        assert_eq!(last_json_object(noisy).unwrap()["next_sequence"], 4);
        assert!(last_json_object("nothing here").is_none());
    }

    #[test]
    fn an_agent_message_is_one_text_block_and_the_rest_is_the_threads() {
        let update = agent_message("a1", "the answer");
        assert_eq!(update["sessionUpdate"], "agent_message");
        assert_eq!(update["messageId"], "a1");
        assert_eq!(update["content"][0]["type"], "text");
        assert_eq!(update["content"][0]["text"], "the answer");
        assert!(
            update.get("sequence").is_none(),
            "the sequence is the thread's to give, not the update's"
        );
    }
}
