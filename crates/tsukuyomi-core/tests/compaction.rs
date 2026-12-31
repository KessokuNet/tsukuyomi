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
use tsukuyomi_core::compact::{SUMMARY_HEAD, Summary};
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

/// A model that answers a summarization request with [`SUMMARY_TEXT`] (or fails
/// it, when `fail_summary`), and any other request with a plain answer,
/// keeping what each turn was handed so the test can read the projection.
struct Summarizing {
    fail_summary: bool,
    summarized: Mutex<usize>,
    asked: Mutex<Vec<String>>,
}

const SUMMARY_TEXT: &str = "SUMMARY: the goal was x, done is y";

impl Summarizing {
    fn new(fail_summary: bool) -> Self {
        Self {
            fail_summary,
            summarized: Mutex::new(0),
            asked: Mutex::new(Vec::new()),
        }
    }

    /// Every non-summary request's history, flattened to its JSON text.
    fn asked_texts(&self) -> Vec<String> {
        self.asked.lock().expect("a lock").clone()
    }
}

#[async_trait]
impl Model for Summarizing {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        // rig's `preamble(..)` builder puts the system text first in the
        // history; there is no preamble field to read back.
        let preamble = request
            .chat_history
            .first()
            .map(|message| serde_json::to_string(&**message).unwrap_or_default())
            .unwrap_or_default();
        if preamble.contains("context summarization") {
            *self.summarized.lock().expect("a lock") += 1;
            if self.fail_summary {
                return Err(tsukuyomi_core::Error::Model("the summarizer is down".to_string()));
            }
            let body: String = request
                .chat_history
                .iter()
                .map(|message| serde_json::to_string(&**message).unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n");
            // The oldest lines are dropped first when the span does not fit the
            // summarizer's own window, so the check is that *a* labelled line of the
            // transcript reached it, not that a particular one survived.
            assert!(
                body.contains("<conversation>") && body.contains("]: "),
                "serialized as a transcript: {body:.200}"
            );
            return Ok(ModelReply::text(SUMMARY_TEXT));
        }
        self.asked.lock().expect("a lock").push(
            request
                .chat_history
                .iter()
                .map(|message| serde_json::to_string(&**message).unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n"),
        );
        Ok(ModelReply::text("answered"))
    }
}

/// A long plain-text conversation: soft trimming has no tool results to take,
/// so only a summary can make it fit. The first message carries
/// `EARLYMARKER`, the last user message `RECENTMARKER`.
fn long_transcript() -> Vec<Message> {
    let mut messages = Vec::new();
    for index in 0..10 {
        let marker = if index == 0 {
            "EARLYMARKER "
        } else if index == 9 {
            "RECENTMARKER "
        } else {
            ""
        };
        messages.push(Message::user(format!(
            "{marker}question {index} {}",
            "u".repeat(1_500)
        )));
        messages.push(Message::Assistant(AssistantMessage::new(vec![
            AssistantContent::Text(Text::new(format!("answer {index} {}", "a".repeat(1_500)))),
        ])));
    }
    messages
}

/// A window the long transcript cannot fit, keeping a small tail verbatim.
fn tight() -> ContextBudget {
    ContextBudget::new(4_000)
        .with_reserve(0)
        .with_keep_recent_tokens(800)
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

    // The summarizer is down, so what is left is the soft trim. A conversation whose summary
    // cannot be had is sent at the brim of the window rather than not at all, and the
    // transcript stays whole — the property this test has always pinned.
    let model = Summarizing::new(true);
    // Window far too small for the conversation, nothing reserved, a small tail kept verbatim
    // so there is a span to summarize: every result that may go, goes.
    let config = RunConfig::new(RunSpec::default())
        .with_budget(ContextBudget::new(2_000).with_reserve(0).with_keep_recent_tokens(800));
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
    assert_eq!(
        *model.summarized.lock().expect("a lock"),
        1,
        "the summary was tried before the trim"
    );
    assert!(outcome.summary_error.is_some(), "and failed");

    // What the model read: the older results replaced by markers, the newest ones whole.
    let asked = model.asked_texts();
    assert_eq!(asked.len(), 1);
    assert!(
        asked[0].contains("[read returned"),
        "the oldest result went from the request"
    );
    assert!(
        asked[0].contains(&"x".repeat(PAYLOAD)),
        "and only what had to go, went"
    );

    // What the store kept: the conversation, every result whole, plus the turn that just
    // ended. Compaction is a projection, so this is the property that matters.
    let stored = store.load(CONVERSATION).await.expect("a read").messages;
    let kept = payloads(&stored);
    assert_eq!(kept.len(), EXCHANGES, "nothing was dropped");
    for payload in &kept {
        assert_eq!(payload.len(), PAYLOAD, "and nothing was shortened");
    }
}

/// Regression for kaguya@bocchi on 2026-12-31: a conversation that no longer fit the window
/// verbatim was sent at the brim of it anyway, because the decision to summarize was taken
/// after `soft` had trimmed the projection to fit. The endpoint refused every turn for length
/// and nothing could shrink the request. Trimming is a projection, so a history that only fits
/// that way is summarized first.
#[tokio::test]
async fn a_conversation_that_only_trimming_fits_is_summarized_first() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let mut whole = vec![Message::user("what is in this file?")];
    whole.extend(transcript());
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    // A window the conversation fits only once its oldest results are marked: over the limit
    // verbatim, under it after the trim. The kept tail is small enough that the span before it
    // is worth summarizing.
    let model = Summarizing::new(false);
    let config = RunConfig::new(RunSpec::default())
        .with_budget(ContextBudget::new(2_000).with_reserve(0).with_keep_recent_tokens(800));
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(CONVERSATION, &config, "and now?", Stop::AtDone)
        .await
        .expect("the turn");

    assert_eq!(
        *model.summarized.lock().expect("a lock"),
        1,
        "the summary is asked for, not skipped for a trimmed projection"
    );
    assert!(outcome.summary.is_some(), "a summary was recorded");
    assert!(outcome.summary_error.is_none());
    let asked = model.asked_texts();
    assert_eq!(asked.len(), 1);
    assert!(asked[0].contains(SUMMARY_HEAD), "the turn read the summary");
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

#[tokio::test]
async fn when_soft_trimming_is_not_enough_the_turn_summarizes_and_continues() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let whole = long_transcript();
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let model = Summarizing::new(false);
    let config = RunConfig::new(RunSpec::default()).with_budget(tight());
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(CONVERSATION, &config, "and now?", Stop::AtDone)
        .await
        .expect("the turn");

    let summary = outcome.summary.clone().expect("a summary was recorded");
    assert!(summary.text.contains("SUMMARY:"), "{}", summary.text);
    assert_eq!(summary.from, 0);
    assert!(summary.after < summary.before, "{summary:?}");
    assert!(outcome.summary_error.is_none());
    assert_eq!(*model.summarized.lock().expect("a lock"), 1, "one summary call");

    // The turn itself was handed summary + recent entries, never the early span.
    let asked = model.asked_texts();
    assert_eq!(asked.len(), 1);
    assert!(asked[0].contains(SUMMARY_HEAD), "{}…", &asked[0][..200.min(asked[0].len())]);
    assert!(asked[0].contains(SUMMARY_TEXT));
    assert!(asked[0].contains("RECENTMARKER"), "the recent tail stayed verbatim");
    assert!(!asked[0].contains("EARLYMARKER"), "the summarized span stopped being sent");

    // The transcript is whole: every seeded message, unchanged, plus the turn.
    let stored = store.load(CONVERSATION).await.expect("a read");
    assert_eq!(stored.summary, Some(summary));
    assert_eq!(&stored.messages[..whole.len()], &whole[..], "nothing lost or reordered");
}

#[tokio::test]
async fn a_failed_summary_leaves_the_old_context_intact_and_the_turn_runs() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let whole = long_transcript();
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let model = Summarizing::new(true);
    let config = RunConfig::new(RunSpec::default()).with_budget(tight());
    let outcome = Driver::new(&model, &NoTools, &store)
        .drive(CONVERSATION, &config, "and now?", Stop::AtDone)
        .await
        .expect("the turn still runs");

    assert!(outcome.summary.is_none());
    let error = outcome.summary_error.expect("the failure is reported");
    assert!(error.contains("down"), "{error}");
    // What the turn read is the old context — the early span included.
    let asked = model.asked_texts();
    assert!(asked[0].contains("EARLYMARKER"), "the old context stood");
    assert!(!asked[0].contains(SUMMARY_HEAD));
    let stored = store.load(CONVERSATION).await.expect("a read");
    assert!(stored.summary.is_none(), "nothing was recorded");
    assert_eq!(&stored.messages[..whole.len()], &whole[..]);
}

#[tokio::test]
async fn a_manual_compaction_records_a_summary_a_fresh_handle_resumes_from() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let root = scratch.path().join("store");
    let whole = long_transcript();
    FileRunStore::new(&root)
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let model = Summarizing::new(false);
    let store = FileRunStore::new(&root);
    let driver = Driver::new(&model, &NoTools, &store);
    let compacted = driver
        .compact(CONVERSATION, &tight())
        .await
        .expect("the compaction");
    let summary = compacted.summary.clone().expect("something was summarized");
    let first_through = summary.through;
    assert!(compacted.after < compacted.before);
    assert_eq!(compacted.after, summary.after);

    // A fresh store handle over the same root resumes from the summary, and
    // the next span starts where this one stopped when it is compacted again.
    let fresh = FileRunStore::new(&root);
    let stored = fresh.load(CONVERSATION).await.expect("a read");
    assert_eq!(stored.summary, Some(summary));
    assert_eq!(stored.messages, whole, "the transcript never moved");

    // A manual compaction is forced: a second call folds the tail the first
    // kept, starting where the first stopped.
    let again = Driver::new(&model, &NoTools, &fresh)
        .compact(CONVERSATION, &tight())
        .await
        .expect("the second compaction");
    let second = again.summary.expect("the kept tail is folded too");
    assert_eq!(second.from, first_through);
    assert!(second.through > second.from);
}

#[tokio::test]
async fn manual_compaction_forces_a_fold_that_fits() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let whole = long_transcript();
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");

    let roomy = ContextBudget::new(1_000_000)
        .with_reserve(0)
        .with_keep_recent_tokens(1_000_000);
    let model = Summarizing::new(false);
    let compacted = Driver::new(&model, &NoTools, &store)
        .compact(CONVERSATION, &roomy)
        .await
        .expect("the forced summary");
    let summary = compacted.summary.expect("forced even though everything fits");
    assert_eq!(summary.from, 0);
    assert!(summary.through > 0 && summary.through < whole.len());

    let tool_messages = transcript();
    store
        .save("soft", TurnState::finished(&tool_messages))
        .await
        .expect("the tool conversation is stored");
    let soft = Driver::new(&Remembers::default(), &NoTools, &store)
        .compact_soft("soft", &ContextBudget::new(1_000_000).with_reserve(0))
        .await
        .expect("the forced soft pass");
    assert_eq!(soft.results, EXCHANGES - 3, "every trimmable old result went");
    assert!(soft.after < soft.before);
}

#[tokio::test]
async fn a_second_compaction_starts_at_the_first_ones_through() {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path().join("store"));
    let whole = long_transcript();
    store
        .save(CONVERSATION, TurnState::finished(&whole))
        .await
        .expect("the conversation is stored");
    let model = Summarizing::new(false);
    let driver = Driver::new(&model, &NoTools, &store);
    let first = driver
        .compact(CONVERSATION, &tight())
        .await
        .expect("the first")
        .summary
        .expect("a summary");
    // Grow the conversation well past the kept tail again.
    let mut grown = whole.clone();
    for index in 0..6 {
        grown.push(Message::user(format!("more {index} {}", "m".repeat(1_500))));
        grown.push(Message::Assistant(AssistantMessage::new(vec![
            AssistantContent::Text(Text::new(format!("more {index} {}", "b".repeat(1_500)))),
        ])));
    }
    store
        .save(CONVERSATION, TurnState::finished(&grown))
        .await
        .expect("the grown conversation is stored by appending");
    let second = driver
        .compact(CONVERSATION, &tight())
        .await
        .expect("the second")
        .summary
        .expect("a second summary");
    assert_eq!(second.from, first.through, "the span starts at the previous through");
    assert!(second.through > first.through);
    let kept: Summary = store.load(CONVERSATION).await.expect("a read").summary.expect("a summary");
    assert_eq!(kept, second, "the newest summary is the one in force");
}
