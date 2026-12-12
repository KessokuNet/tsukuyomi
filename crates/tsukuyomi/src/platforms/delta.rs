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
//!   `agent_message` is one answer.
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
//!   (1s, 2s, 4s, … capped at 60s), and every failure is logged by thread —
//!   never silent, never a guess about the files;
//! * ending the mount is a deliberate shutdown only: the platform stops the
//!  watch, then
//!   ends the mount connection so uploads can confirm. A crash of this process
//!   also ends it (children are `kill_on_drop`), and a lost connection is a
//!  rejoin,
//!   not a release — the checkouts stay put either way.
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

use a2a::SendMessageResponse;
use a2a_server::RequestHandler;
use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tsukuyomi_store::SurrealRunStore;

use super::{Error, Platform, Stop, request, stopped};
use crate::wire::Wire;

/// The producer name Delta records this agent under.
pub const SOURCE: &str = "tsukuyomi";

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

    /// `delta …`, answered by its stdout.
    async fn cli(args: &[&str]) -> Result<Value, Error> {
        let output = Command::new("delta")
            .args(args)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|error| format!("`delta` cannot be run: {error}"))?;
        if !output.status.success() {
            let said = String::from_utf8_lossy(&output.stderr);
            return Err(format!("delta {}: {}", args.join(" "), said.trim()).into());
        }
        Ok(serde_json::from_slice(&output.stdout)?)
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
            "--json",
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
            "--json",
        ])
        .await?;
        status["producer"]["next_sequence"]
            .as_u64()
            .ok_or_else(|| format!("delta thread status said no next_sequence: {status}").into())
    }

    /// Append one update to `thread`, numbered as the thread says, and answer its id.
    async fn append(&self, update: Value) -> Result<String, Error> {
        let thread = self.thread.as_str();
        let sequence = self.next_sequence().await?;
        let message_id = update["messageId"].as_str().unwrap_or_default().to_string();
        let record = json!({
            "schemaVersion": 1,
            "sequence": sequence,
            "update": update,
        });
        let mut child = Command::new("delta")
            .args([
                "thread",
                "append",
                thread,
                "--source",
                SOURCE,
                "--external-id",
                thread,
                "--producer-name",
                &self.producer,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("`delta` cannot be run: {error}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(format!("{record}\n").as_bytes()).await?;
            // Dropping it is the end of the record: `append` reads until its input closes.
        }
        let output = child.wait_with_output().await?;
        if !output.status.success() {
            let said = String::from_utf8_lossy(&output.stderr);
            return Err(format!("delta thread append: {}", said.trim()).into());
        }
        Ok(message_id)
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
                        checkout["directory"].as_str().unwrap_or_default().to_string(),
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
}

impl Watched {
    /// Read one line, answering the turn it owes when it owes one.
    fn feed(&mut self, line: &str) -> Option<Wake> {
        let event: Value = serde_json::from_str(line).ok()?;
        match event["type"].as_str()? {
            "ready" => {
                self.live = false;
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
            // `turn`, `presence`, `worktrees`, `children`, `producer.turn`: the thread's state,
            // which a turn is not waiting on.
            _ => None,
        }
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
    /// One `delta thread mount --owner <owner>` child holds the mount while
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
            let mut child = match Command::new("delta")
                .args(["thread", "mount", &self.thread, "--owner", &owner])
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
                    // confirm uploads before any temporary checkout is removed.
                    let _ = child.kill().await;
                    tracing::info!(thread = %self.thread, owner = %owner, "Delta mount released at shutdown");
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
            if let Ok(checkouts) = self.checkouts().await {
                if last_checkouts.as_ref() != Some(&checkouts) {
                    tracing::warn!(thread = %self.thread, owner = %owner, checkouts = ?checkouts, "Delta checkouts changed while the mount was down");
                    last_checkouts = Some(checkouts);
                }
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
        let next = self.next_sequence().await?;
        tracing::info!(thread = %self.thread, next_sequence = next, "watching a Delta thread");

        let mut watching = Command::new("delta")
            .args([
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
                continue;
            };
            let from = wake
                .author
                .map(|author| format!("delta:@{author}"))
                .unwrap_or_else(|| "delta:someone".to_string());
            let sent = request(&self.thread, &from, &wake.text);
            let params = a2a_server::ServiceParams::new();
            let answer = match wire.send_message(&params, sent).await {
                Ok(SendMessageResponse::Message(answer)) => answer,
                Ok(SendMessageResponse::Task(task)) => {
                    tracing::warn!(task = %task.id, "a Delta message was answered with a task");
                    continue;
                }
                Err(error) => {
                    tracing::error!(%error, thread = %self.thread, "a Delta message was not answered");
                    continue;
                }
            };
            // Silence is an answer here too: nothing to say writes no record.
            let said = answer.text().unwrap_or_default();
            if said.trim().is_empty() {
                continue;
            }
            if let Err(error) = self.append(agent_message(&answer.message_id, said)).await {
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
            .append(agent_message(&id, text))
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
