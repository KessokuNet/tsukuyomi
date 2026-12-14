//! The boundary rule, as behaviour rather than prose.
//!
//! Two things are worth proving about it:
//!
//! * a checkpoint written after a tool batch, loaded again, wants a **model** call — rig
//!   re-emits an open `CallTools`, and the whole point of `settle` is that it cannot be
//!   open;
//! * a batch with a call unanswered has no way to become a checkpoint.

use async_trait::async_trait;
use rig_core::completion::message::{Message, ToolResultContent, UserContent};
use rig_core::completion::CompletionRequest;
use tsukuyomi_core::model::has_tool_result;
use tsukuyomi_core::{
    Checkpoint, Driver, Error, FileRunStore, Model, ModelReply, Run, RunConfig, RunSpec, RunStore,
    Status, Step, Stop, ToolDef, ToolHost,
};

const CONVERSATION: &str = "boundary";

/// Calls `say` twice on its first turn, then answers once it is answered.
struct CallsTwice;

#[async_trait]
impl Model for CallsTwice {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            return Ok(ModelReply::text("answered"));
        }
        ModelReply::tool_calls(vec![
            ("call-a", "say", serde_json::json!({ "text": "first" })),
            ("call-b", "say", serde_json::json!({ "text": "second" })),
        ])
    }
}

struct Say;

#[async_trait]
impl ToolHost for Say {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new("say", "say it", serde_json::json!({}))])
    }

    async fn execute(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        Ok(serde_json::json!({ "ok": true }))
    }
}

fn config() -> RunConfig {
    RunConfig::new(RunSpec::default())
        .with_tools(&[ToolDef::new("say", "say it", serde_json::json!({}))])
        .expect("a tool list")
}

#[tokio::test]
async fn a_checkpoint_after_tools_wants_a_model_call_not_the_tools_again() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));

    let driver = Driver::new(&CallsTwice, &Say, &store);
    driver
        .drive(CONVERSATION, &config(), "go", Stop::AfterFirstToolBatch)
        .await
        .expect("the half turn");

    let checkpoint = store
        .load(CONVERSATION)
        .await
        .expect("a read")
        .run
        .expect("a checkpoint is on disk");
    assert_eq!(checkpoint.turn(), 1, "one model call behind it");
    assert!(!checkpoint.is_done());

    // The property: a resumed run's next step is asking the model, never running the batch
    // it already ran. rig re-emits an *open* step; `settle` closed it.
    let mut run = checkpoint.into_unsettled();
    match run.step(&config()).expect("a step") {
        Step::Model { .. } => {}
        Step::Tools(_) => panic!("a settled run must not ask for its tools again"),
        Step::Done(_) => panic!("the run is not done"),
    }
}

#[tokio::test]
async fn a_batch_with_a_call_unanswered_cannot_be_settled() {
    let mut run = Run::start("go")
        .with_history(std::iter::empty())
        .into_unsettled();

    // Ask the model; the stub answers with two calls.
    let Step::Model { request, .. } = run.step(&config()).expect("a model step") else {
        panic!("a fresh run asks the model first");
    };
    let reply = CallsTwice.complete(*request).await.expect("an answer");
    run.accept(reply).expect("the turn is accepted");

    let Step::Tools(mut batch) = run.step(&config()).expect("a tool step") else {
        panic!("a turn with two calls asks for tools next");
    };
    assert_eq!(batch.open().len(), 2);

    batch
        .answer(0, serde_json::json!({"ok": true}))
        .expect("answer the first");
    // The second call is still open — and one open call is a side effect that has not
    // happened yet, so there is no checkpoint to be had.
    match batch.settle(run) {
        Err(Error::OpenToolCall { index }) => assert_eq!(index, 1),
        Err(other) => panic!("wrong error: {other}"),
        Ok(_) => panic!("a batch with an open call must not settle"),
    }
}

#[tokio::test]
async fn a_checkpoint_survives_being_written_and_read() {
    let run = Run::start("hello");
    let checkpoint = run.checkpoint();
    let json = checkpoint.to_json().expect("a checkpoint serializes");
    let read = Checkpoint::from_json(&json).expect("and reads back");
    assert_eq!(read.turn(), 0);
    assert!(!read.is_done());
}

/// Answers with what the last tool result said, once it has one.
struct Echoes;

#[async_trait]
impl Model for Echoes {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            let said = format!("{:?}", request.chat_history);
            return Ok(ModelReply::text(said));
        }
        ModelReply::tool_calls(vec![("call-a", "say", serde_json::json!({ "text": "x" }))])
    }
}

#[tokio::test]
async fn what_arrives_during_a_run_is_read_with_the_next_tool_result_and_kept() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let steer = || {
        (asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0)
            .then(|| "[m2 alice] the staging one".to_string())
    };
    let outcome = Driver::new(&Echoes, &Say, &store)
        .with_steer(&steer)
        .drive(CONVERSATION, &config(), "deploy it", Stop::AtDone)
        .await
        .expect("the turn");
    let answer = outcome.response.expect("done").output();
    assert!(
        answer.contains("the staging one"),
        "the model read it: {answer}"
    );
    let kept = store.load(CONVERSATION).await.expect("a read").messages;
    assert!(
        serde_json::to_string(&kept)
            .unwrap()
            .contains("arrived while you worked"),
        "the transcript keeps it"
    );
}

/// A host answering every call with one fixed value.
struct Returns(serde_json::Value);

#[async_trait]
impl ToolHost for Returns {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new("say", "say it", serde_json::json!({}))])
    }

    async fn execute(
        &self,
        _name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        Ok(self.0.clone())
    }
}

/// Answers with whether the tool result it was handed carried an image.
struct ReportsImage;

#[async_trait]
impl Model for ReportsImage {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if !has_tool_result(&request) {
            return ModelReply::tool_calls(vec![(
                "call-a",
                "say",
                serde_json::json!({ "text": "x" }),
            )]);
        }
        let saw_image = request.chat_history.iter().any(|message| {
            matches!(
                message.as_ref(),
                Message::User { content }
                    if content.iter().any(|part| matches!(
                        part,
                        UserContent::ToolResult(result)
                            if result.content.iter().any(|content| matches!(content, ToolResultContent::Image(_)))
                    ))
            )
        });
        Ok(ModelReply::text(if saw_image {
            "saw image"
        } else {
            "saw text"
        }))
    }
}

#[tokio::test]
async fn a_read_image_result_reaches_the_model_as_an_image() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Returns(serde_json::json!({
        "type": "image", "data": "aGVsbG8=", "mimeType": "image/png"
    }));
    let outcome = Driver::new(&ReportsImage, &host, &store)
        .drive(CONVERSATION, &config(), "look", Stop::AtDone)
        .await
        .expect("the turn");
    assert_eq!(
        outcome.response.expect("done").output(),
        "saw image",
        "the model was handed the picture, not its base64 as text"
    );
}

#[tokio::test]
async fn a_malformed_image_result_stays_text_for_the_model() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    // Image-shaped, but a type this conversion does not carry (and a payload
    // that is not base64 at all): the model gets the JSON text, as before.
    let host = Returns(serde_json::json!({
        "type": "image", "data": "not base64 at all!", "mimeType": "image/tiff"
    }));
    let outcome = Driver::new(&ReportsImage, &host, &store)
        .drive(CONVERSATION, &config(), "look", Stop::AtDone)
        .await
        .expect("the turn");
    assert_eq!(outcome.response.expect("done").output(), "saw text");
}

/// Calls a tool only the caller answers, then answers once it is answered.
struct CallsClient;

#[async_trait]
impl Model for CallsClient {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            return Ok(ModelReply::text("done"));
        }
        ModelReply::tool_calls(vec![(
            "call-x",
            "client__lookup",
            serde_json::json!({ "q": "x" }),
        )])
    }
}

/// A host that refuses the client's calls: reaching `execute` with one is
/// the bug these tests exist to catch, so it says so rather than running it.
struct RefusesClient;

#[async_trait]
impl ToolHost for RefusesClient {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new(
            "client__lookup",
            "looked up by the caller",
            serde_json::json!({}),
        )])
    }

    async fn execute(
        &self,
        name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        assert!(
            !name.starts_with("client__"),
            "the client's call ran on the agent's host: {name}"
        );
        Ok(serde_json::json!({ "ok": true }))
    }
}

#[tokio::test]
async fn a_clients_tool_call_suspends_the_run_and_its_answer_resumes_it() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let config = RunConfig::new(RunSpec::default())
        .with_tools(&[ToolDef::new(
            "client__lookup",
            "looked up by the caller",
            serde_json::json!({}),
        )])
        .expect("a tool list");
    let external = vec!["client__lookup".to_string()];
    let driver = Driver::new(&CallsClient, &RefusesClient, &store)
        .with_external_tools(&external);

    let first = driver
        .drive(CONVERSATION, &config, "go", Stop::AtDone)
        .await
        .expect("the drive suspends on the client's call");
    assert_eq!(first.status, Status::Suspended);
    assert_eq!(first.pending.len(), 1, "the open call is handed back");
    assert_eq!(first.pending[0].name, "client__lookup");
    assert_eq!(
        first.pending[0].id.as_deref(),
        Some("call-x"),
        "by the id the caller answers it with"
    );
    let waiting = store
        .load(CONVERSATION)
        .await
        .expect("a read")
        .run
        .expect("the run is checkpointed, call still open");

    let second = driver
        .drive_with_answers(
            CONVERSATION,
            &config,
            "go",
            Stop::AtDone,
            &[("call-x".to_string(), "the answer".to_string())],
        )
        .await
        .expect("the answer resumes the run");
    assert!(second.resumed, "the checkpointed run, not a new one");
    assert_eq!(second.status, Status::Done);
    assert_eq!(
        second.response.expect("done").output(),
        "done",
        "the model read the caller's result and finished"
    );
    assert!(
        store
            .load(CONVERSATION)
            .await
            .expect("a read")
            .run
            .is_none(),
        "no run is left in flight: {waiting:?}"
    );
}

#[tokio::test]
async fn a_cancelled_drive_clears_its_checkpoint_and_ends_without_the_turn() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let cancelled = std::sync::atomic::AtomicBool::new(true);
    let check = || cancelled.load(std::sync::atomic::Ordering::SeqCst);
    let outcome = Driver::new(&Echoes, &Say, &store)
        .with_cancel(&check)
        .drive(CONVERSATION, &config(), "go", Stop::AtDone)
        .await;
    assert!(outcome.is_err(), "a cancelled drive does not finish");
    let stored = store.load(CONVERSATION).await.expect("a read");
    assert!(stored.run.is_none(), "the checkpoint is cleared, not resumed");
    assert!(
        stored.messages.is_empty(),
        "the partial turn is not appended to the transcript"
    );
}
