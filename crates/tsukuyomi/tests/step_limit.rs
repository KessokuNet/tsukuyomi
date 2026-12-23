//! The step limit, visible: the 2026-12-14 runaway turn pinned at the agent.
//!
//! That turn looped identical tool calls until rig refused the step at the
//! budget, the turn failed, and the surface posted nothing — a silent
//! failure. The loop breaker (core) handles the identical half; these are
//! the halves only the agent owns:
//!
//! * a turn that spends its whole budget (varying its calls, so no breaker
//!   fires) settles as a visible step-limit answer, its trace recording
//!   exhaustion rather than a clean finish — and settles *finished*, so
//!   the next turn in that conversation starts fresh instead of resuming
//!   a spent budget into an instant refusal, forever (the live wedge of
//!   2026-12-14, un-wedged by hand in the store that day);
//! * an ordinary failure still fails the turn — visibility is for the
//!   step limit, not a blanket;
//! * a task conversation does not share the chat tier: it may spend past
//!   the chat budget and finish, nested or root;
//! * neither does an OpenAI API conversation: its steps stream to the
//!   caller and dropping the response cancels the turn, so it finishes
//!   past the chat budget too.

use std::fmt::Debug;
use std::sync::{Arc, Mutex, Once, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use rig_core::completion::CompletionRequest;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::{Hub, Message};
use tsukuyomi_core::{
    Error, FileRunStore, Model, ModelReply, RunStore, ToolDef, ToolHost,
};

const TIMEOUT: Duration = Duration::from_secs(30);
const ROOT_TASK: &str = "task:01ARZ3NDEKTSV4RRFFQ69G5FAV";
const NESTED_TASK: &str = "discord:111/222/01ARZ3NDEKTSV4RRFFQ69G5FAV/01BX5ZZKBKACTAV9WEVGEMMVRZ";

/// A model that calls `say` with a fresh argument each time, `tool_calls`
/// times, then answers — or fails outright, for the pinned Err path.
struct Scripted {
    calls: std::sync::atomic::AtomicUsize,
    tool_calls: usize,
    fail: bool,
}

impl Scripted {
    fn tooling(tool_calls: usize) -> Arc<Self> {
        Arc::new(Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
            tool_calls,
            fail: false,
        })
    }

    fn failing() -> Arc<Self> {
        Arc::new(Self {
            calls: std::sync::atomic::AtomicUsize::new(0),
            tool_calls: 0,
            fail: true,
        })
    }
}

#[async_trait]
impl Model for Scripted {
    async fn complete(&self, _request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if self.fail {
            return Err(Error::Model("provider exploded".to_string()));
        }
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if n < self.tool_calls {
            ModelReply::tool_call(format!("call-{n}"), "say", serde_json::json!({ "n": n }))
        } else {
            Ok(ModelReply::text("done"))
        }
    }
}

#[derive(Default, Clone)]
struct SayHost {
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl ToolHost for SayHost {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new("say", "say it", serde_json::json!({}))])
    }

    async fn execute(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        self.executions.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(serde_json::json!({ "ok": true }))
    }
}

/// One agent over a fresh file store: the hub to ask, the store it runs on,
/// and the scratch keeping that store's directory alive.
struct Rig {
    hub: Hub<Agent>,
    store: Arc<FileRunStore>,
    _scratch: tempfile::TempDir,
}

async fn rig(model: Arc<Scripted>) -> Rig {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = Arc::new(FileRunStore::new(scratch.path().join("store")));
    let host = SayHost::default();
    let spec = RunSpec {
        preamble: Some("Call `say`, then answer.".to_string()),
        ..RunSpec::default()
    };
    let agent = Agent::new(model, Arc::new(host), store.clone(), spec)
        .await
        .expect("the host answers with its catalogue");
    Rig {
        hub: Hub::new(agent),
        store,
        _scratch: scratch,
    }
}

/// Ask `hello` in `context` and await the turn: its answer text, or its
/// failure flattened to words.
async fn ask(rig: &Rig, context: &str) -> Result<String, String> {
    let slot = rig
        .hub
        .ask(context, Message::say("hello").by("alice"))
        .await
        .map_err(|error| error.to_string())?;
    let answer = timeout(TIMEOUT, slot)
        .await
        .map_err(|_| "the turn timed out".to_string())?
        .map_err(|_| "the context ended under the ask".to_string())?
        .map_err(|error| error.to_string())?;
    Ok(answer.text.clone())
}

/// One agent over a fresh file store, asked `hello` in `context`; the turn's
/// answer (or its failure, flattened to words) beside the store it ran on.
async fn turn(
    context: &str,
    model: Arc<Scripted>,
) -> (Result<String, String>, Arc<FileRunStore>, tempfile::TempDir) {
    let rig = rig(model).await;
    let result = ask(&rig, context).await;
    let store = rig.store.clone();
    let scratch = rig._scratch;
    rig.hub.shutdown().await;
    (result, store, scratch)
}

/// Events captured under a subscriber installed once for this binary: what
/// the turn span recorded, as only a layer can read it back.
#[derive(Clone)]
struct Capture(Arc<Mutex<Vec<String>>>);

struct Fields(Vec<String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.push(format!("{}={:?}", field.name(), value));
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        self.0.lock().expect("the capture lock").push(format!(
            "{} {}",
            event.metadata().name(),
            fields.0.join(" ")
        ));
    }
}

fn captured() -> Arc<Mutex<Vec<String>>> {
    static CAPTURE: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();
    static INSTALLED: Once = Once::new();
    let captured = CAPTURE.get_or_init(|| Arc::new(Mutex::new(Vec::new())));
    INSTALLED.call_once(|| {
        use tracing_subscriber::prelude::*;
        let _ = tracing_subscriber::registry()
            .with(Capture(captured.clone()))
            .try_init();
    });
    captured.clone()
}

#[tokio::test]
async fn a_chat_turn_that_spends_its_budget_answers_visibly() {
    let seen = captured();
    // Distinct arguments forever: the loop breaker must not save this one.
    let model = Scripted::tooling(usize::MAX);
    let (result, store, _scratch) = turn("terminal:step-limit", model).await;
    let answer = result.expect("exhaustion is an answer, not a silent failure");
    assert!(
        answer.contains("hit my step limit") && answer.contains("gave up"),
        "the visible answer says plainly what happened: {answer}"
    );
    assert!(answer.contains("32"), "and names the chat budget: {answer}");
    let stored = store.load("terminal:step-limit").await.expect("a read");
    assert!(stored.run.is_none(), "the exhausted run settled, not dangling");
    let seen = seen.lock().expect("the capture lock");
    assert!(
        seen.iter()
            .any(|line| line.contains("turn.settled") && line.contains("step_limit")),
        "the trace records exhaustion, not a clean done: {seen:?}"
    );
}

/// The wedge, at the agent: an exhausted run left open is resumed by the
/// next turn and refused instantly, forever (verified live 2026-12-14 —
/// the DM had to be marked done by hand in the store). Settled finished by
/// the driver, the next ask in the same conversation starts a fresh run:
/// the model is called again (a whole new budget's worth here, since this
/// model never finishes) instead of the door being refused at.
#[tokio::test]
async fn the_turn_after_exhaustion_starts_fresh_not_wedged() {
    let model = Scripted::tooling(usize::MAX);
    let rig = rig(model.clone()).await;
    let first = ask(&rig, "terminal:wedged").await.expect("the first turn answers");
    assert!(first.contains("hit my step limit"), "{first}");
    let spent = model.calls.load(std::sync::atomic::Ordering::SeqCst);
    let second = ask(&rig, "terminal:wedged")
        .await
        .expect("the next turn runs fresh, not refused at the door");
    assert!(second.contains("hit my step limit"), "{second}");
    assert_eq!(
        model.calls.load(std::sync::atomic::Ordering::SeqCst) - spent,
        32,
        "a fresh budget was spent calling the model again"
    );
    rig.hub.shutdown().await;
}

#[tokio::test]
async fn a_non_exhaustion_error_still_fails_the_turn() {
    let (result, _store, _scratch) = turn("terminal:explodes", Scripted::failing()).await;
    let error = result.expect_err("an ordinary failure is still a failure");
    assert!(
        error.contains("the turn failed") && !error.contains("step limit"),
        "an ordinary failure still fails the turn (the hub's generic failure, not a visible step-limit answer): {error}"
    );
}

#[tokio::test]
async fn an_api_turn_may_spend_past_the_chat_budget_and_finish() {
    // 40 distinct tool calls, then an answer: past the chat tier's 32, in
    // an OpenAI API conversation (`openai:<key>`), whose caller sees every
    // step stream and can cancel by dropping the response.
    let model = Scripted::tooling(40);
    let (result, _store, _scratch) = turn("openai:steps", model).await;
    assert_eq!(
        result.expect("an API turn finishes past the chat budget"),
        "done"
    );
}

#[tokio::test]
async fn a_task_turn_may_spend_past_the_chat_budget_and_finish() {
    // 40 distinct tool calls, then an answer: past the chat tier's 32 in
    // both the root (`task:<ulid>`) and nested (`<parent>/<ulid>/<ulid>`)
    // task formations.
    for context in [ROOT_TASK, NESTED_TASK] {
        let model = Scripted::tooling(40);
        let (result, _store, _scratch) = turn(context, model).await;
        assert_eq!(
            result.expect("a task turn finishes past the chat budget"),
            "done",
            "in {context}"
        );
    }
}
