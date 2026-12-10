//! What the model reads is a projection; what the store keeps is the transcript.
//!
//! Soft compaction is only worth having if those two stay separate: the conversation in the
//! store keeps every result whole, and a turn sends less of it when the window says so. A
//! compaction that rewrote the transcript would pass every unit test in
//! [`tsukuyomi_core::compact`] and still lose the conversation.

use std::sync::Mutex;

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use rig_core::completion::Message;
use rig_core::completion::message::{
    AssistantContent, Text, ToolCall, ToolFunction, ToolResult, ToolResultContent, UserContent,
};
use rig_core::message::{AssistantMessage, CallId, ToolName};
use tsukuyomi_core::{
    ContextBudget, Driver, FileRunStore, Model, ModelReply, RunConfig, RunSpec, RunStore, Stop,
    ToolDef, ToolHost, TurnState,
};

const CONVERSATION: &str = "compaction";

/// How much of the fake tool's answer is worth of history, in bytes.
const PAYLOAD: usize = 2_000;

/// How many calls and answers the stored conversation has.
const EXCHANGES: usize = 6;

/// Answers, keeping the history it was handed so the test can look at it.
#[derive(Default)]
struct Remembers {
    seen: Mutex<Vec<Message>>,
}

#[async_trait]
impl Model for Remembers {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        *self.seen.lock().expect("a lock") = request
            .chat_history
            .iter()
            .map(|message| (**message).clone())
            .collect();
        Ok(ModelReply::text("answered"))
    }
}

/// No tools: what a turn with nothing to call has.
struct NoTools;

#[async_trait]
impl ToolHost for NoTools {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }

    async fn execute(
        &self,
        name: &str,
        _arguments: &serde_json::Value,
    ) -> tsukuyomi_core::Result<serde_json::Value> {
        Err(tsukuyomi_core::Error::Tool(format!("there is no `{name}`")))
    }
}

/// `EXCHANGES` calls of `read` and the `PAYLOAD` bytes each one returned.
fn transcript() -> Vec<Message> {
    let mut messages = Vec::new();
    for index in 0..EXCHANGES {
        let id = format!("call_{index}");
        let name = ToolName::new("read").expect("a tool name");
        messages.push(Message::Assistant(AssistantMessage::new(vec![
            AssistantContent::ToolCall(ToolCall::new(
                CallId::from_wire(&id),
                ToolFunction::new(name.clone(), serde_json::json!({})),
            )),
        ])));
        messages.push(Message::User {
            content: vec![UserContent::ToolResult(ToolResult {
                call: CallId::from_wire(&id),
                name,
                content: vec![ToolResultContent::Text(Text::new("x".repeat(PAYLOAD)))],
                is_error: false,
            })],
        });
    }
    messages
}

/// The text of every tool result in `messages`.
fn payloads(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|message| {
            let Message::User { content } = message else {
                return None;
            };
            let UserContent::ToolResult(result) = content.first()? else {
                return None;
            };
            let ToolResultContent::Text(text) = result.content.first()? else {
                return None;
            };
            Some(text.text.clone())
        })
        .collect()
}

#[tokio::test]
async fn a_full_window_shortens_the_request_and_never_the_transcript() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let whole = transcript();
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let model = Remembers::default();
    // A window far too small for the conversation, with nothing reserved: every result that
    // may go, goes.
    let config =
        RunConfig::new(RunSpec::default()).with_budget(ContextBudget::new(2_000).with_reserve(0));
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(CONVERSATION, &config, "and now?", Stop::AtDone)
        .await
        .expect("the turn");

    // The turn happened, and it says what it trimmed.
    let compaction = outcome
        .compaction
        .expect("a conversation this long is trimmed");
    assert_eq!(compaction.results, EXCHANGES - 3, "the newest three stay");
    assert!(compaction.after < compaction.before);

    // What the model read: the older results replaced by markers, the newest ones whole.
    let seen = payloads(&model.seen.lock().expect("a lock"));
    assert_eq!(seen.len(), EXCHANGES);
    assert!(
        seen[0].starts_with("[read returned"),
        "the oldest went: {}",
        seen[0]
    );
    assert!(seen[0].len() < PAYLOAD, "and it went from the request");
    assert_eq!(seen[EXCHANGES - 1].len(), PAYLOAD, "the newest is whole");

    // What the store kept: the conversation, every result whole, plus the turn that just
    // ended. Compaction is a projection, so this is the property that matters.
    let stored = store.load(CONVERSATION).await.expect("a read").messages;
    let kept = payloads(&stored);
    assert_eq!(kept.len(), EXCHANGES, "nothing was dropped");
    for payload in &kept {
        assert_eq!(payload.len(), PAYLOAD, "and nothing was shortened");
    }
}

#[tokio::test]
async fn a_window_big_enough_sends_the_conversation_untouched() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    store
        .save(CONVERSATION, TurnState::finished(&transcript()))
        .await
        .expect("the conversation is stored");

    let model = Remembers::default();
    let config = RunConfig::new(RunSpec::default()).with_budget(ContextBudget::new(200_000));
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(CONVERSATION, &config, "and now?", Stop::AtDone)
        .await
        .expect("the turn");

    assert!(
        outcome.compaction.is_none(),
        "nothing to trim, nothing trimmed"
    );
    let seen = payloads(&model.seen.lock().expect("a lock"));
    assert!(seen.iter().all(|payload| payload.len() == PAYLOAD));
}

#[tokio::test]
async fn a_profile_with_no_window_sends_the_conversation_as_it_is() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    store
        .save(CONVERSATION, TurnState::finished(&transcript()))
        .await
        .expect("the conversation is stored");

    let model = Remembers::default();
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(
            CONVERSATION,
            &RunConfig::new(RunSpec::default()),
            "and now?",
            Stop::AtDone,
        )
        .await
        .expect("the turn");

    assert!(outcome.compaction.is_none());
    assert_eq!(
        payloads(&model.seen.lock().expect("a lock")).len(),
        EXCHANGES
    );
}
