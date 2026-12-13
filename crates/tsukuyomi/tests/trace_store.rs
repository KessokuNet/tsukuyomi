//! The trace store against the live server: begin, span, finish, and the
//! tail read that `/trace` polls — one episode whole, its spans nested.
//!
//! Prints `trace_store: SKIPPED` without `SURREALDB_AUTH`; a skip is not a
//! pass.

use chrono::{TimeDelta, Utc};
use surrealdb::types::{Datetime, Object};
use tsukuyomi::schema;
use tsukuyomi_store::model::SpanStatus;
use tsukuyomi_store::{SurrealConfig, Traces, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let mut config = tsukuyomi::config::Config::load()
        .expect("the configuration file, when there is one")
        .store()
        .expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

async fn live(database: &str) -> Option<Traces> {
    let Some(mut config) = address() else {
        println!("trace_store: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("trace_store: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Traces::new(db))
}

#[tokio::test]
async fn an_episode_round_trips_whole() {
    let Some(traces) = live("trace_roundtrip").await else {
        return;
    };
    let mut attrs = Object::new();
    attrs.insert("turn.events", 2i64);
    let (trace, root, trace_id) = traces
        .begin(
            "turn",
            Some("discord:#trace"),
            attrs,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaa1",
        )
        .await
        .expect("the episode opens");
    assert_eq!(trace_id.len(), 32, "a 32-hex tracer id: {trace_id}");

    let mut span_attrs = Object::new();
    span_attrs.insert("tool.name", "note");
    let (tool_span, tool_span_id) = traces
        .span(
            &trace,
            Some(root.clone()),
            None,
            "tool.call",
            SpanStatus::Unset,
            None,
            span_attrs,
            Datetime::now(),
            "aaaaaaaaaaaaaaa2",
        )
        .await
        .expect("the span is kept");
    let mut done = Object::new();
    done.insert("tool.ms", 3i64);
    traces
        .finish_span(&tool_span, SpanStatus::Ok, None, done)
        .await
        .expect("the span closes");
    traces
        .finish_span(&root, SpanStatus::Ok, None, Object::new())
        .await
        .expect("the root closes");
    let mut facts = Object::new();
    facts.insert("turn.calls", 1i64);
    traces
        .finish(&trace, SpanStatus::Ok, facts)
        .await
        .expect("the episode closes");

    let since = Utc::now() - TimeDelta::minutes(1);
    let got = traces.since(since, 10).await.expect("the tail reads");
    assert_eq!(got.len(), 1, "one episode since: {got:?}");
    let episode = &got[0];
    assert_eq!(episode.name, "turn");
    assert_eq!(episode.trace_id, trace_id);
    assert_eq!(episode.status, SpanStatus::Ok);
    assert!(episode.ended_at.is_some(), "the episode ended");
    assert_eq!(
        episode.spans.len(),
        2,
        "root and tool span: {:?}",
        episode.spans
    );

    let root_span = &episode.spans[0];
    assert_eq!(
        root_span.name, "turn",
        "the root span is the episode's name"
    );
    assert_eq!(root_span.status, SpanStatus::Ok);
    assert!(root_span.end_at.is_some());

    let tool = &episode.spans[1];
    assert_eq!(tool.name, "tool.call");
    assert_eq!(tool.span_id, tool_span_id);
    assert_eq!(
        tool.parent.as_deref(),
        Some(root_span.span_id.as_str()),
        "the tool span hangs off the root (by tracer span id, as live frames name it)"
    );
    assert_eq!(tool.trace_id, trace_id, "spans carry their episode's id");
    // Attributes written at span start and merged at finish both read
    // back (regression: the read path dropped them to {} while the
    // rows held them, so /trace streamed empty attributes).
    assert_eq!(
        tool.attributes.get("tool.name"),
        Some(&serde_json::json!("note"))
    );
    assert_eq!(tool.attributes.get("tool.ms"), Some(&serde_json::json!(3)));
}

#[tokio::test]
async fn an_error_episode_keeps_its_reason() {
    let Some(traces) = live("trace_error").await else {
        return;
    };
    let (trace, root, _) = traces
        .begin(
            "turn",
            None,
            Object::new(),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "bbbbbbbbbbbbbbb1",
        )
        .await
        .expect("the episode opens");
    traces
        .finish_span(
            &root,
            SpanStatus::Error,
            Some("the model said no".into()),
            Object::new(),
        )
        .await
        .expect("the root closes in error");
    let mut facts = Object::new();
    facts.insert("turn.error", "the model said no");
    traces
        .finish(&trace, SpanStatus::Error, facts)
        .await
        .expect("the episode closes in error");

    let got = traces
        .since(Utc::now() - TimeDelta::minutes(1), 10)
        .await
        .expect("the tail reads");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].status, SpanStatus::Error);
    assert_eq!(got[0].spans[0].error.as_deref(), Some("the model said no"));
}
