//! A model calling a tool it was not offered — a renamed MCP tool, a typo —
//! is answered as a failed call the model reads, not a turn that fails and
//! leaves a checkpoint to be resumed into the same refusal forever.

use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use tsukuyomi_core::{
    Driver, FileRunStore, Model, ModelReply, RunConfig, RunSpec, RunStore, Status, Stop, ToolDef,
    ToolHost,
};

const CONVERSATION: &str = "invalid-tool-call";

/// Calls a tool that is not in the catalogue once, then answers once the
/// refusal reaches the history.
#[derive(Default)]
struct CallsUnknownTool {
    calls: AtomicUsize,
}

#[async_trait]
impl Model for CallsUnknownTool {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if format!("{:?}", request.chat_history).contains("is not a tool you can call") {
            return Ok(ModelReply::text("sorry, wrong name"));
        }
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        ModelReply::tool_call(format!("call-{n}"), "ghost.tool", serde_json::json!({}))
    }
}

#[derive(Default)]
struct Nothing;

#[async_trait]
impl ToolHost for Nothing {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(vec![ToolDef::new("say", "say it", serde_json::json!({}))])
    }

    async fn execute(
        &self,
        name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        Err(tsukuyomi_core::Error::Tool(format!("`{name}` ran")))
    }
}

#[tokio::test]
async fn an_unknown_tool_call_is_a_failed_result_not_a_failed_turn() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let host = Nothing;
    let model = CallsUnknownTool::default();
    let config = RunConfig::new(RunSpec::default())
        .with_tools(&[ToolDef::new("say", "say it", serde_json::json!({}))])
        .expect("a tool list");

    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config, "go", Stop::AtDone)
        .await
        .expect("the turn settles, the model reads the refusal");
    assert_eq!(outcome.status, Status::Done);
    assert_eq!(
        outcome.response.expect("done").output(),
        "sorry, wrong name"
    );
    let kept = store.load(CONVERSATION).await.expect("a read");
    assert!(
        serde_json::to_string(&kept.messages)
            .unwrap()
            .contains("is not a tool you can call"),
        "the transcript keeps the refusal the model read"
    );

    // A second turn in the same conversation is not wedged by a stale checkpoint.
    let model = CallsUnknownTool::default();
    let outcome = Driver::new(&model, &host, &store)
        .drive(CONVERSATION, &config, "go again", Stop::AtDone)
        .await
        .expect("the next turn runs");
    assert_eq!(outcome.status, Status::Done);
}
