//! The middle: a context's batch becomes one turn, and the answer is spoken.
//!
//! What this pins is the join the shard and the loop cannot check between themselves: two
//! messages that arrive together reach the model as *one* prompt (so one note is written,
//! not two), the answer goes to the speaker, and the conversation is in the store afterwards
//! so the next turn carries it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tsukuyomi::agent::{Agent, Speaker};
use tsukuyomi::channels::{Arrival, ContextId, Hub, TurnError};
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi_core::{FileRunStore, RunStore};

const TIMEOUT: Duration = Duration::from_secs(10);

/// A speaker that records what was said and lets the test wait for it.
struct Recorder {
    said: Mutex<Vec<(String, String)>>,
    signal: mpsc::UnboundedSender<String>,
}

#[async_trait]
impl Speaker for Recorder {
    async fn say(&self, context: &ContextId, text: &str) -> Result<(), TurnError> {
        self.said
            .lock()
            .expect("the recorder is not poisoned")
            .push((context.to_string(), text.to_string()));
        let _ = self.signal.send(text.to_string());
        Ok(())
    }
}

#[tokio::test]
async fn a_batch_of_arrivals_is_one_turn_and_the_answer_is_spoken() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");
    let store = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let host = Arc::new(NoteToolHost::new(&log));
    let (signal, mut said) = mpsc::unbounded_channel();
    let speaker = Arc::new(Recorder {
        said: Mutex::new(Vec::new()),
        signal,
    });

    let spec = RunSpec {
        preamble: Some("Call `note` once, then answer.".to_string()),
        ..RunSpec::default()
    };
    let agent = Agent::new(
        Arc::new(OfflineModel),
        host.clone(),
        store.clone(),
        speaker.clone(),
        spec,
    )
    .await
    .expect("the host answers with its catalogue");

    let hub = Hub::new(agent);
    hub.deliver("terminal:kaguya", Arrival::say("hello").by("kaguya"))
        .await
        .expect("a fresh hub accepts");
    hub.deliver("terminal:kaguya", Arrival::say("and again"))
        .await
        .expect("a fresh hub accepts");

    let answer = timeout(TIMEOUT, said.recv())
        .await
        .expect("a turn should have finished")
        .expect("the hub should still be open");
    assert_eq!(answer, ANSWER);

    // One turn, so one execution of the tool — the batch reached the model as one prompt.
    assert_eq!(
        NoteToolHost::executions(&log).expect("the log"),
        1,
        "two arrivals must not become two turns"
    );
    let conversation = store
        .load("terminal:kaguya")
        .await
        .expect("the conversation");
    assert!(
        !conversation.messages.is_empty(),
        "the turn is kept for the next one"
    );
    assert!(
        conversation.run.is_none(),
        "and its run is no longer in flight"
    );

    hub.shutdown().await;
}
