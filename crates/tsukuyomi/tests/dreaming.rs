//! Dreaming against the live server: old rows pruned, fresh rows kept,
//! the window's edge itself kept, work still running kept, and a policy
//! with every window off pruning nothing.
//!
//! Prints `dreaming: SKIPPED` without `SURREALDB_AUTH`; a skip is not a
//! pass.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use surrealdb::engine::any::Any;
use surrealdb::types::{Datetime, Object, RecordId};
use surrealdb::Surreal;
use tsukuyomi::config::DreamingSetting;
use tsukuyomi::dreaming::Dreaming;
use tsukuyomi::schema;
use tsukuyomi_store::TypedStore;
use tsukuyomi_store::model::{
    Conversation, ConversationKind, Routine, RoutineRun, RoutineRunResult, Run, RunState, Span,
    SpanStatus, Step, Trace,
};
use tsukuyomi_store::{Dreaming as StoreDreaming, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";

/// The window's edge every test prunes against.
fn before() -> DateTime<Utc> {
    "2026-12-04T12:00:00Z".parse().unwrap()
}

fn at(when: DateTime<Utc>) -> Datetime {
    Datetime::from(when)
}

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

struct Live {
    typed: TypedStore<Any>,
    dreaming: StoreDreaming,
}

async fn live(database: &str) -> Option<Live> {
    let Some(mut config) = address() else {
        println!("dreaming: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("dreaming: {} on {NAMESPACE}/{database}", config.url);
    let db: Surreal<Any> = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Live {
        typed: TypedStore::new(db),
        dreaming: StoreDreaming::new(SurrealRunStore::new(config)),
    })
}

/// One finished episode and its root span, started at `started`, ended at
/// `ended` — the shape the harness's tracer writes per turn.
async fn episode(live: &Live, tag: &str, started: DateTime<Utc>, ended: Option<DateTime<Utc>>) -> (RecordId, RecordId) {
    let trace = live
        .typed
        .create(
            Trace::TABLE,
            Trace {
                id: None,
                trace_id: format!("dreaming{tag}00000000000000000000"),
                name: "turn".to_string(),
                conversation: None,
                run: None,
                wake: None,
                root: None,
                status: SpanStatus::Ok,
                attributes: Object::new(),
                started_at: at(started),
                ended_at: ended.map(at),
            },
        )
        .await
        .expect("the episode is kept");
    let trace_id = trace.id.clone().expect("the episode has an id");
    let span = live
        .typed
        .create(
            Span::TABLE,
            Span {
                id: None,
                span_id: format!("dreamingspan{tag}"),
                trace: trace_id.clone(),
                parent: None,
                name: "turn".to_string(),
                conversation: None,
                status: SpanStatus::Ok,
                error: None,
                attributes: Object::new(),
                links: Vec::new(),
                start_at: at(started),
                end_at: ended.map(at),
            },
        )
        .await
        .expect("the span is kept");
    (trace_id, span.id.expect("the span has an id"))
}

async fn trace_kept(live: &Live, id: &RecordId) -> bool {
    live.typed.select::<Trace>(id.clone()).await.expect("reading the episode").is_some()
}

async fn span_kept(live: &Live, id: &RecordId) -> bool {
    live.typed.select::<Span>(id.clone()).await.expect("reading the span").is_some()
}

#[tokio::test]
async fn old_rows_pruned_fresh_and_boundary_rows_kept() {
    let Some(live) = live("dreaming_prune").await else { return };
    let edge = before();
    let old = edge - TimeDelta::hours(1);
    let fresh = edge + TimeDelta::hours(1);

    // Traces: one of each — old and finished, exactly at the edge, fresh,
    // and old but still open (a turn in flight is kept however old).
    let (old_trace, old_span) = episode(&live, "old", old, Some(old + TimeDelta::minutes(5))).await;
    let (edge_trace, _) = episode(&live, "edge", edge, Some(edge + TimeDelta::minutes(5))).await;
    let (fresh_trace, _) = episode(&live, "fresh", fresh, Some(fresh + TimeDelta::minutes(5))).await;
    let (open_trace, _) = episode(&live, "open", old, None).await;

    // A conversation and a finished run, for the steps and firings.
    let conversation = live
        .typed
        .create(
            Conversation::TABLE,
            Conversation {
                id: None,
                key: "discord:#dreaming".to_string(),
                kind: ConversationKind::Dm,
                place: None,
                person: None,
                parent: None,
                title: None,
                entry_count: 0,
                last_entry_at: None,
                read_seq: 0,
                created_at: at(old),
                updated_at: at(old),
            },
        )
        .await
        .expect("the conversation");
    let conversation_id = conversation.id.expect("the conversation has an id");
    let run = live
        .typed
        .create(
            Run::TABLE,
            Run {
                id: None,
                conversation: conversation_id.clone(),
                state: RunState::Done,
                open: None,
                checkpoint: None,
                model: None,
                provider: None,
                turns: 3,
                resumes: 0,
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                cached_input_tokens: 0,
                stop_reason: None,
                error: None,
                started_at: at(old),
                updated_at: at(old),
                ended_at: Some(at(fresh)),
            },
        )
        .await
        .expect("the run");
    let run_id = run.id.expect("the run has an id");

    // Steps at old, edge and fresh, every one carrying a raw payload.
    let mut steps = Vec::new();
    for (turn, when) in [(0, old), (1, edge), (2, fresh)] {
        let mut raw = Object::new();
        raw.insert("model", "x");
        let step = live
            .typed
            .create(
                Step::TABLE,
                Step {
                    id: None,
                    run: run_id.clone(),
                    conversation: conversation_id.clone(),
                    turn,
                    provider: "p".to_string(),
                    model: "m".to_string(),
                    input_tokens: 1,
                    output_tokens: 1,
                    total_tokens: 2,
                    cached_input_tokens: 0,
                    stop_reason: None,
                    latency_ms: None,
                    request_messages: 1,
                    tools_offered: 0,
                    raw_request: Some(raw.clone()),
                    raw_response: Some(raw),
                    error: None,
                    at: at(when),
                    ended_at: Some(at(when)),
                },
            )
            .await
            .expect("the step");
        steps.push(step.id.expect("the step has an id"));
    }

    // Firings: old and finished, exactly at the edge, fresh, and old but
    // still running.
    let routine = live
        .typed
        .create(
            Routine::TABLE,
            Routine {
                id: None,
                name: "nightly".to_string(),
                every_ms: Some(86_400_000),
                cron: None,
                tz: None,
                note: Some("nightly".to_string()),
                brief: None,
                kind: Some("note".to_string()),
                profile: None,
                enabled: true,
                place: Some("discord:#dreaming".to_string()),
                command: None,
                timeout_ms: 0,
                next_at: None,
                failing: false,
                created_at: at(old),
            },
        )
        .await
        .expect("the routine");
    let routine_id = routine.id.expect("the routine has an id");
    let mut firings = Vec::new();
    for (result, when) in [
        (RoutineRunResult::Exit, old),
        (RoutineRunResult::Exit, edge),
        (RoutineRunResult::Exit, fresh),
        (RoutineRunResult::Running, old),
    ] {
        let firing = live
            .typed
            .create(
                RoutineRun::TABLE,
                RoutineRun {
                    id: None,
                    routine: routine_id.clone(),
                    result,
                    exit_code: Some(0),
                    output: None,
                    child: None,
                    wake: None,
                    started_at: at(when),
                    ended_at: Some(at(when)),
                },
            )
            .await
            .expect("the firing");
        firings.push(firing.id.expect("the firing has an id"));
    }

    assert_eq!(live.dreaming.prune_traces(edge).await.expect("pruning traces"), 1, "only the old finished episode");
    assert!(!trace_kept(&live, &old_trace).await, "the old episode went");
    assert!(!span_kept(&live, &old_span).await, "its span went with it");
    assert!(trace_kept(&live, &edge_trace).await, "the episode at the edge is kept");
    assert!(trace_kept(&live, &fresh_trace).await, "the fresh episode is kept");
    assert!(trace_kept(&live, &open_trace).await, "the still-open episode is kept however old");
    assert_eq!(live.dreaming.prune_traces(edge).await.expect("pruning again"), 0, "a second pass finds none");

    assert_eq!(live.dreaming.clear_step_payloads(edge).await.expect("clearing payloads"), 1, "only the old step's payload");
    let emptied = live.typed.select::<Step>(steps[0].clone()).await.expect("reading the old step").expect("the old step row stands");
    assert!(emptied.raw_request.is_none() && emptied.raw_response.is_none(), "emptied: {emptied:?}");
    for kept in &steps[1..] {
        let step = live.typed.select::<Step>(kept.clone()).await.expect("reading a kept step").expect("the step stands");
        assert!(step.raw_request.is_some(), "a kept step keeps its payload: {step:?}");
    }

    assert_eq!(live.dreaming.prune_routine_runs(edge).await.expect("pruning firings"), 1, "only the old finished firing");
    let gone = live.typed.select::<RoutineRun>(firings[0].clone()).await.expect("reading the old firing");
    assert!(gone.is_none(), "the old firing went");
    for kept in &firings[1..] {
        assert!(
            live.typed.select::<RoutineRun>(kept.clone()).await.expect("reading a kept firing").is_some(),
            "edge, fresh and still-running firings are kept"
        );
    }
}

#[tokio::test]
async fn a_policy_with_every_window_off_prunes_nothing() {
    let Some(live) = live("dreaming_off").await else { return };
    let edge = before();
    let (old_trace, _) = episode(&live, "off", edge - TimeDelta::days(30), Some(edge - TimeDelta::days(29))).await;

    let off = DreamingSetting {
        traces: None,
        routine_runs: None,
        step_payloads: None,
        every: Duration::from_secs(3_600),
    };
    assert!(Dreaming::new(live.dreaming.clone(), off).is_none(), "no sweep is armed");
    assert!(trace_kept(&live, &old_trace).await, "the old episode stands: nothing ran");

    // And the on policy's pass prunes against now-less-window exactly:
    // seven days before `edge + 7d` is the edge itself, which is kept.
    let on = DreamingSetting {
        traces: Some(Duration::from_secs(7 * 86_400)),
        routine_runs: None,
        step_payloads: None,
        every: Duration::from_secs(3_600),
    };
    let dreaming = Dreaming::new(live.dreaming.clone(), on).expect("the sweep is armed");
    let pruned = dreaming.pass(edge + TimeDelta::days(7)).await.expect("the pass ran");
    assert_eq!(pruned.traces, 1, "the episode before the edge went");
    assert!(!trace_kept(&live, &old_trace).await, "the old episode went");
}
