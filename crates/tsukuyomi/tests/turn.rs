//! The middle: a context's batch becomes one turn, and its answer reaches whoever asked.
//!
//! What this pins is the join the shard and the loop cannot check between themselves: two
//! messages that arrive together reach the model as *one* prompt (so one note is written,
//! not two), both askers are handed that turn's one answer, and the conversation is in the
//! store afterwards so the next turn carries it.

use std::sync::Arc;
use std::time::Duration;

use rig_agent::run::RunSpec;
use tokio::time::timeout;
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::{Hub, Message};
use tsukuyomi::offline::{ANSWER, NoteToolHost, OfflineModel};
use tsukuyomi_core::{FileRunStore, RunStore};

const TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn a_batch_of_arrivals_is_one_turn_and_both_are_answered() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let log = scratch.path().join("tools.log");
    let store = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let host = Arc::new(NoteToolHost::new(&log));

    let spec = RunSpec {
        preamble: Some("Call `note` once, then answer.".to_string()),
        ..RunSpec::default()
    };
    let agent = Agent::new(Arc::new(OfflineModel), host.clone(), store.clone(), spec)
        .await
        .expect("the host answers with its catalogue");

    let hub = Hub::new(agent);
    let first = hub
        .ask("terminal:kaguya", Message::say("hello").by("kaguya"))
        .await
        .expect("a fresh hub accepts");
    let second = hub
        .ask("terminal:kaguya", Message::say("and again"))
        .await
        .expect("a fresh hub accepts");

    let first = timeout(TIMEOUT, first)
        .await
        .expect("a turn should have finished")
        .expect("the context is still there")
        .expect("the turn succeeded");
    let second = timeout(TIMEOUT, second)
        .await
        .expect("a turn should have finished")
        .expect("the context is still there")
        .expect("the turn succeeded");
    assert_eq!(first.text, ANSWER);
    assert_eq!(first, second, "one turn answered both");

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
