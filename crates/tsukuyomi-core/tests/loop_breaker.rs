//! The runaway turn, as behaviour: the 2026-12-14 incident pinned three ways.
//!
//! A DM turn looped the model through identical `bash curl` and attachment
//! `read` calls until rig refused the step at the budget, and the turn failed
//! with nothing posted anywhere. These tests pin the three defences that
//! replace that silence, at the layer that owns them:
//!
//! * a third identical call is answered with a warning, never executed;
//! * distinct arguments are never the breaker's business;
//! * spending the budget is the typed `StepLimit`, settled, not a refusal
//!   the caller has to recognise by its wording.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use tsukuyomi_core::{
    Driver, Error, FileRunStore, Model, ModelReply, RunConfig, RunSpec, RunStore, Status, Stop,
    ToolDef, ToolHost,
};

const CONVERSATION: &str = "loop-breaker";

fn config() -> RunConfig {
    RunConfig::new(RunSpec::default())
        .with_tools(&[ToolDef::new("say", "say it", serde_json::json!({}))])
        .expect("a tool list")
}

/// A host that counts: the executions are the assertion.
#[derive(Default, Clone)]
struct Counting {
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl ToolHost for Counting {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new("say", "say it", serde_json::json!({}))])
    }

    async fn execute(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok(serde_json::json!({ "ok": true }))
    }
}

/// Calls `say` with the same arguments forever — object keys in alternating
/// order, so only a canonicalized identity sees them as one call — until the
/// history carries the loop warning, then answers.
#[derive(Default)]
struct RepeatsIdentically {
    calls: AtomicUsize,
}

#[async_trait]
impl Model for RepeatsIdentically {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if format!("{:?}", request.chat_history).contains("Loop detected") {
            return Ok(ModelReply::text("done"));
        }
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let arguments = if n % 2 == 0 {
            serde_json::json!({ "a": 1, "b": 2 })
        } else {
            serde_json::json!({ "b": 2, "a": 1 })
        };
        ModelReply::tool_call(format!("call-{n}"), "say", arguments)
    }
}

/// Calls `say` with a fresh argument each time, `calls` times, then answers.
struct VariesArguments {
    calls: AtomicUsize,
    limit: usize,
}

#[async_trait]
impl Model for VariesArguments {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n < self.limit {
            ModelReply::tool_call(format!("call-{n}"), "say", serde_json::json!({ "n": n }))
        } else {
            Ok(ModelReply::text("done"))
        }
    }
}

#[tokio::test]
async fn a_third_identical_call_is_answered_not_executed() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Counting::default();
    let model = RepeatsIdentically::default();

    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config(), "go", Stop::AtDone)
        .await
        .expect("the warning gives the model steps to finish in");
    assert_eq!(outcome.status, Status::Done);
    assert_eq!(
        outcome.response.expect("done").output(),
        "done",
        "the model read the warning and answered"
    );
    assert_eq!(
        host.executions.load(Ordering::SeqCst),
        2,
        "the identical call executed twice at most"
    );
    let kept = store.load(CONVERSATION).await.expect("a read").messages;
    assert!(
        serde_json::to_string(&kept)
            .unwrap()
            .contains("Loop detected"),
        "the transcript keeps the warning the model read"
    );
}

#[tokio::test]
async fn distinct_arguments_are_never_blocked() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Counting::default();
    let model = VariesArguments {
        calls: AtomicUsize::new(0),
        limit: 5,
    };

    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config(), "go", Stop::AtDone)
        .await
        .expect("varying calls run their course");
    assert_eq!(outcome.status, Status::Done);
    assert_eq!(
        host.executions.load(Ordering::SeqCst),
        5,
        "every distinct call executed"
    );
}

#[tokio::test]
async fn a_spent_budget_is_the_typed_step_limit_and_settles_the_run() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Counting::default();
    // Distinct arguments forever: the breaker never fires, only the budget ends it.
    let model = VariesArguments {
        calls: AtomicUsize::new(0),
        limit: usize::MAX,
    };
    let config = config().with_max_turns(2);

    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config, "go", Stop::AtDone)
        .await;
    assert!(
        matches!(outcome, Err(Error::StepLimit { max_turns: 2 })),
        "budget exhaustion is typed: {outcome:?}"
    );
    let stored = store.load(CONVERSATION).await.expect("a read");
    assert!(
        stored.run.is_none(),
        "settled, not left in flight to refuse again on resume"
    );
    assert!(
        stored.messages.is_empty(),
        "the partial turn is abandoned, as a cancelled turn's is"
    );
}

/// The wedge this settlement exists to prevent (verified live in prod,
/// 2026-12-14): an exhausted checkpoint left open is resumed by the next
/// turn, whose budget is already spent, so rig refuses instantly — every
/// message, forever, until someone marks the run done by hand. Settled
/// finished, the next turn starts fresh and the model is called again.
#[tokio::test]
async fn the_turn_after_exhaustion_starts_fresh_not_wedged() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Counting::default();
    let model = VariesArguments {
        calls: AtomicUsize::new(0),
        limit: usize::MAX,
    };
    let config = config().with_max_turns(2);
    let driver = Driver::new(&model, &host, &store);
    let exhausted = driver
        .drive(CONVERSATION, &config, "go", Stop::AtDone)
        .await;
    assert!(matches!(exhausted, Err(Error::StepLimit { max_turns: 2 })));

    let fresh = VariesArguments {
        calls: AtomicUsize::new(0),
        limit: 0,
    };
    let outcome = Driver::new(&fresh, &host, &store)
        .drive(CONVERSATION, &config, "again", Stop::AtDone)
        .await
        .expect("the next turn runs, it does not resume the spent budget");
    assert_eq!(outcome.status, Status::Done);
    assert_eq!(
        outcome.response.expect("done").output(),
        "done"
    );
    assert_eq!(
        fresh.calls.load(Ordering::SeqCst),
        1,
        "the model was actually called again, not refused at the door"
    );
}
