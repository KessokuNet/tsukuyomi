//! The judge's classifiers, replayed from cassettes: System One through `rig-typesafeai`, and
//! OpenAI's Decisions API through tsukuyomi's own rig wire.
//!
//! The cassettes are written by hand in rig-cassette's format, from the wire pi speaks, and
//! matched by shape: the state carries the time it was asked, so its words differ on every
//! run while its fields do not. A recording replaces one with `RIG_PROVIDER_TEST_MODE=record`
//! and a key, as in rig's own suites.

use std::path::PathBuf;

use chrono::Utc;
use rig_cassette::http::{CassetteMode, CassetteSpec, ProviderCassette, RecordVia};
use tsukuyomi::judge::{Judge, Line, Verdict};

fn cassette(provider: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/cassettes")
        .join(provider)
        .join("judge.yaml")
}

fn conversation() -> Vec<Line> {
    vec![Line {
        id: Some("discord:#1/2".into()),
        author: Some("discord:@3".into()),
        author_is: None,
        text: "is the deploy done?".into(),
        at: Utc::now(),
        new: true,
        files: Vec::new(),
    }]
}

async fn replay(provider: &'static str, upstream: &str) -> ProviderCassette {
    ProviderCassette::start_at(
        RecordVia::Proxy,
        provider,
        CassetteSpec::new("judge").shape_matched(),
        upstream,
        CassetteMode::Replay,
        cassette(provider),
    )
    .await
}

#[tokio::test]
async fn a_system_one_classifier_answers_both_questions() {
    let cassette = replay("typesafe", "https://api.typesafe.ai/v1").await;
    let judge = Judge::system_one(
        cassette.api_key("JEV_TOKEN"),
        "jev-latest",
        Some(&cassette.base_url()),
        "jev/jev-latest",
        0.5,
    )
    .with_retries(Vec::new());
    let verdict = judge
        .judge("Kaguya", "the deploys", "discord:#1", &conversation())
        .await
        .expect("the recorded answer");
    cassette.finish().await;
    assert_eq!(
        verdict,
        Verdict {
            related: 0.93,
            respond: 0.81
        }
    );
    assert!(verdict.wakes(judge.threshold()));
}

#[tokio::test]
async fn openai_decisions_answers_both_questions() {
    let cassette = replay("openai", "https://api.openai.com/v1").await;
    let judge = Judge::decisions(
        cassette.api_key("OPENAI_API_KEY"),
        "gpt-decisions",
        Some(&cassette.base_url()),
        "openai/gpt-decisions",
        0.5,
    )
    .with_retries(Vec::new());
    let verdict = judge
        .judge("Kaguya", "the deploys", "discord:#1", &conversation())
        .await
        .expect("the recorded answer");
    cassette.finish().await;
    assert_eq!(
        verdict,
        Verdict {
            related: 0.2,
            respond: 0.1
        }
    );
    assert!(!verdict.wakes(judge.threshold()));
}
