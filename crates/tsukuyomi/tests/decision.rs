//! The `decision` tool over the judge's classifiers, replayed from cassettes:
//! System One (Jev, through `rig-typesafeai`'s native choice/score) and
//! OpenAI's Decisions API (through tsukuyomi's own rig wire), each answering
//! one predicate, one choice and one score in a single evaluation.
//!
//! The cassettes are written by hand in rig-cassette's format and matched by
//! shape, as in `judge.rs` (there the state carries the time it was asked;
//! here the request is fixed, so only the scenario name differs).

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use rig_cassette::http::{CassetteMode, CassetteSpec, ProviderCassette, RecordVia};
use serde_json::{Value, json};
use tsukuyomi::decision::{ClassifierDecider, Decider, DecisionTools};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};

fn cassette(provider: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/cassettes")
        .join(provider)
        .join("decision.yaml")
}

async fn replay(provider: &'static str, upstream: &str) -> ProviderCassette {
    ProviderCassette::start_at(
        RecordVia::Proxy,
        provider,
        CassetteSpec::new("decision").shape_matched(),
        upstream,
        CassetteMode::Replay,
        cassette(provider),
    )
    .await
}

/// A host with no tools, for the wrapper's inner side.
struct Empty;

#[async_trait]
impl ToolHost for Empty {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }

    async fn execute(&self, _name: &str, _arguments: &Value) -> Result<Value> {
        Err(Error::Tool("unused".to_string()))
    }
}

/// One question of each type, over a fixed input: the same call against
/// both cassettes.
fn arguments() -> Value {
    json!({
        "input": { "situation": "a team chat message just arrived", "urgent": true },
        "questions": [
            { "name": "is_urgent", "instructions": "Is this urgent?",
              "yes": "it needs action today", "no": "it can wait" },
            { "name": "route", "type": "choice", "instructions": "What should happen?",
              "choices": [
                  { "value": "reply", "description": "answer now" },
                  { "value": "schedule", "description": "send it later today" },
                  "ignore" ] },
            { "name": "importance", "type": "score",
              "instructions": "How important is it?",
              "levels": [
                  { "label": "low", "description": "can wait" },
                  { "label": "medium", "description": "later today" },
                  "high" ] }
        ]
    })
}

/// A distribution entry's probability.
fn probability(entry: &Value) -> f64 {
    entry["probability"].as_f64().expect("a probability")
}

fn assert_close(actual: f64, expected: f64, what: &str) {
    assert!(
        (actual - expected).abs() < 1e-6,
        "{what}: {actual} != {expected}"
    );
}

/// The recorded answers, rendered: the predicate's probability, the choice
/// distribution in the supplied order with its argmax, and the score's
/// distribution with its weighted mean.
fn assert_answers(out: &Value) {
    let answers = out["answers"].as_array().expect("answers");
    assert_eq!(answers.len(), 3);
    assert_eq!(answers[0]["type"], "predicate");
    assert_close(
        answers[0]["probability"].as_f64().unwrap(),
        0.87,
        "predicate",
    );
    let distribution: Vec<f64> = answers[1]["probabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(probability)
        .collect();
    assert_eq!(distribution.len(), 3);
    assert_close(distribution[0], 0.2, "reply");
    assert_close(distribution[1], 0.7, "schedule");
    assert_close(distribution[2], 0.1, "ignore");
    assert_eq!(answers[1]["choice"], "schedule");
    assert_close(
        answers[1]["confidence"].as_f64().unwrap(),
        0.7,
        "choice confidence",
    );
    let distribution: Vec<f64> = answers[2]["probabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(probability)
        .collect();
    assert_close(distribution[0], 0.1, "low");
    assert_close(distribution[1], 0.2, "medium");
    assert_close(distribution[2], 0.7, "high");
    assert_close(answers[2]["score"].as_f64().unwrap(), 1.6, "weighted score");
}

#[tokio::test]
async fn systemone_answers_all_three_shapes_in_one_evaluation() {
    let cassette = replay("typesafe", "https://api.typesafe.ai/v1").await;
    let decider: Arc<dyn Decider> = Arc::new(ClassifierDecider::system_one(
        cassette.api_key("JEV_TOKEN"),
        "jev-latest",
        Some(&cassette.base_url()),
        "jev/jev-latest",
    ));
    let tools = DecisionTools::new(Arc::new(Empty)).with_decider(decider);
    // Advertised as the real decider: the description names it, no toy.
    let definitions = tools.definitions().await.unwrap();
    let definition = definitions
        .iter()
        .find(|tool| tool.name == "decision")
        .expect("advertised");
    assert!(
        definition.description.contains("source: jev/jev-latest"),
        "{}",
        definition.description
    );
    assert!(
        !definition.description.contains("toy"),
        "{}",
        definition.description
    );
    let out = tools
        .execute("decision", &arguments())
        .await
        .expect("the recorded answers");
    cassette.finish().await;
    assert_eq!(out["source"], "jev/jev-latest");
    assert_answers(&out);
}

#[tokio::test]
async fn openai_decisions_answers_all_three_shapes() {
    let cassette = replay("openai", "https://api.openai.com/v1").await;
    let decider: Arc<dyn Decider> = Arc::new(ClassifierDecider::decisions(
        cassette.api_key("OPENAI_API_KEY"),
        "gpt-decisions",
        Some(&cassette.base_url()),
        "openai/gpt-decisions",
    ));
    let tools = DecisionTools::new(Arc::new(Empty)).with_decider(decider);
    let out = tools
        .execute("decision", &arguments())
        .await
        .expect("the recorded answers");
    cassette.finish().await;
    assert_eq!(out["source"], "openai/gpt-decisions");
    assert_answers(&out);
}

/// A classifier that cannot be reached is a tool error carrying its reason:
/// the model is told, never handed a probability invented for the shape.
#[tokio::test]
async fn an_unreachable_classifier_is_an_error_not_a_number() {
    let decider: Arc<dyn Decider> = Arc::new(ClassifierDecider::system_one(
        "token".to_string(),
        "jev-latest",
        Some("http://127.0.0.1:1"),
        "jev/jev-latest",
    ));
    let tools = DecisionTools::new(Arc::new(Empty)).with_decider(decider);
    let error = tools.execute("decision", &arguments()).await.unwrap_err();
    let error = error.to_string();
    assert!(error.contains("classifier failed"), "{error}");
}
