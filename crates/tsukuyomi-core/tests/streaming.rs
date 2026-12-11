//! Streaming is an extra channel, not a different loop.
//!
//! A drive with a watcher hands out each model call's fragments as they are produced and
//! settles exactly what a drive without one settles: the same messages, the same answer,
//! nothing left in flight. A model that cannot stream still streams its reply, whole.

use std::sync::Mutex;

use async_trait::async_trait;
use rig_core::completion::{CompletionRequest, Message};
use tsukuyomi_core::model::has_tool_result;
use tsukuyomi_core::{
    Delta, Driver, FileRunStore, Fragment, Model, ModelReply, RunConfig, RunSpec, RunStore, Sink,
    Stop, ToolDef, ToolHost,
};

/// Calls `say`, then answers in three fragments.
struct Streams;

#[async_trait]
impl Model for Streams {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            Ok(ModelReply::text("hello there"))
        } else {
            ModelReply::tool_call("call-1", "say", serde_json::json!({ "text": "hi" }))
        }
    }

    async fn stream(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
    ) -> tsukuyomi_core::Result<ModelReply> {
        if has_tool_result(&request) {
            for piece in ["hel", "lo", " there"] {
                deltas(Delta::Text(piece.to_string()));
            }
        } else {
            deltas(Delta::ToolCall {
                part: 0,
                name: "say".to_string(),
            });
            deltas(Delta::Arguments {
                part: 0,
                json: "{\"text\":".to_string(),
            });
            deltas(Delta::Arguments {
                part: 0,
                json: "\"hi\"}".to_string(),
            });
        }
        self.complete(request).await
    }
}

/// The same model with no stream of its own: the default answers whole.
struct Whole;

#[async_trait]
impl Model for Whole {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        Streams.complete(request).await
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

/// Drive one turn, watched or not, and answer with what it settled and what it streamed.
async fn drive(model: &dyn Model, watched: bool) -> (String, Vec<Message>, Vec<Fragment>) {
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let store = FileRunStore::new(scratch.path());
    let seen = Mutex::new(Vec::new());
    let sink = |fragment: Fragment| seen.lock().expect("not poisoned").push(fragment);
    let mut driver = Driver::new(model, &Say, &store);
    if watched {
        driver = driver.with_events(&sink);
    }
    let outcome = driver
        .drive("streaming", &config(), "say hi", Stop::AtDone)
        .await
        .expect("the turn runs");
    let stored = store.load("streaming").await.expect("the store");
    assert!(stored.run.is_none(), "nothing is left in flight");
    let answer = outcome.response.expect("the turn finished").output();
    (
        answer,
        stored.messages,
        seen.into_inner().expect("not poisoned"),
    )
}

fn text_of(fragments: &[Fragment], call: usize) -> String {
    fragments
        .iter()
        .filter(|fragment| fragment.call == call)
        .filter_map(|fragment| match &fragment.delta {
            Delta::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn fragments_arrive_in_order_and_the_last_calls_text_is_the_answer() {
    let (answer, _, fragments) = drive(&Streams, true).await;
    assert_eq!(answer, "hello there");

    let first: Vec<&Delta> = fragments
        .iter()
        .filter(|f| f.call == 1)
        .map(|f| &f.delta)
        .collect();
    assert!(matches!(first[0], Delta::ToolCall { part: 0, name } if name == "say"));
    let arguments: String = first
        .iter()
        .filter_map(|delta| match delta {
            Delta::Arguments { json, .. } => Some(json.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        arguments, "{\"text\":\"hi\"}",
        "argument fragments keep their order"
    );

    let texts: Vec<&str> = fragments
        .iter()
        .filter(|f| f.call == 2)
        .filter_map(|f| match &f.delta {
            Delta::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(texts, ["hel", "lo", " there"]);
    assert_eq!(
        text_of(&fragments, 2),
        answer,
        "the streamed text is the settled answer"
    );
}

#[tokio::test]
async fn a_watched_turn_settles_what_an_unwatched_one_does() {
    let (plain, plain_messages, none) = drive(&Streams, false).await;
    let (streamed, streamed_messages, some) = drive(&Streams, true).await;
    assert!(none.is_empty(), "nobody watched, so nothing streamed");
    assert!(!some.is_empty());
    assert_eq!(plain, streamed);
    assert_eq!(
        serde_json::to_value(&plain_messages).expect("json"),
        serde_json::to_value(&streamed_messages).expect("json"),
        "the transcript is the same whether or not anybody watched"
    );
}

#[tokio::test]
async fn a_model_that_cannot_stream_hands_over_its_reply_whole() {
    let (answer, _, fragments) = drive(&Whole, true).await;
    assert_eq!(text_of(&fragments, 2), answer);
    assert!(fragments.iter().any(|fragment| matches!(
        &fragment.delta,
        Delta::ToolCalled { id, name, .. } if id == "call-1" && name == "say"
    )));
}
