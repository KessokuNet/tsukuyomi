//! The schema's Rust types against a live server: write every table, read it back, and check
//! that a shape which disagrees with the migrations fails.
//!
//! The point of this test is drift. `schema/migrations` is the schema; `tsukuyomi_store::model`
//! is the same schema written as types; this is what keeps them one document. It writes one
//! row of every table the migrations create, reads it back by id, and compares — so a column
//! that was renamed, retyped or dropped since the type was written fails here, in a test that
//! says which field, rather than in an agent at 3am.
//!
//! It needs a server and a credential, so it is skipped when `SURREALDB_AUTH` (or
//! `SURREAL_AUTH`) is not set — loudly, with the line below, so a green run does not quietly
//! mean "did not check". A `.env` beside the checkout is read first (see `.env.example`), so
//! the compose stack is `cp .env.example .env` and nothing else.
//!
//! ```sh
//! export SURREALDB_AUTH=$(ksecret get service pi key surrealdb-root-basic)
//! cargo test -p tsukuyomi --test roundtrip -- --nocapture
//! ```
//!
//! It writes **only** to a scratch namespace: the default `tsukuyomi_typetest`, or whatever
//! `TSUKUYOMI_TYPETEST_NS` names if that name starts with `typetest`. It refuses to run
//! against anything else — in particular the bot's `kaguya` or the schema's own `tsukuyomi`.
//! It removes and recreates its database on every run, so a run always starts from nothing and
//! proves the migrations apply to an empty database.

use surrealdb::types::{Datetime, Object, RecordId, RecordIdKey, SurrealValue, ToSql, Value};
use tsukuyomi::schema;
use tsukuyomi_store::model::{
    About, Artifact, Carried, Child, ChildOutcome, ChildState, Cited, Conversation,
    ConversationKind, Embedding, Entry, EntryRole, Memory, MemoryKind, Person, Place, PlaceKind,
    Routine, RoutineRun, RoutineRunResult, Run, RunState, Span, SpanStatus, Spawned, Step, Timer,
    TimerSetBy, TimerState, ToolCall, Trace, Wake, WakeReason, WakeState,
};
use tsukuyomi_store::typed::{self, TypedStore};

/// The namespace this test writes to, or a refusal naming what it was asked for.
fn scratch_namespace() -> String {
    let namespace =
        std::env::var("TSUKUYOMI_TYPETEST_NS").unwrap_or_else(|_| "tsukuyomi_typetest".to_string());
    assert!(
        namespace == "tsukuyomi_typetest" || namespace.starts_with("typetest"),
        "this test removes and recreates its database, so it only runs in a scratch namespace \
         (tsukuyomi_typetest, or one starting with `typetest`); it was pointed at `{namespace}`"
    );
    assert!(
        namespace != "tsukuyomi" && namespace != "kaguya",
        "refusing to touch `{namespace}`"
    );
    namespace
}

/// One JSON object, the way several columns hold a payload.
fn object(pairs: &[(&str, Value)]) -> Object {
    let mut object = Object::default();
    for (key, value) in pairs {
        object.insert((*key).to_string(), value.clone());
    }
    object
}

fn now() -> Datetime {
    Datetime::now()
}

#[tokio::test]
async fn every_table_round_trips_through_its_type() {
    // The same `.env` the binary reads, so `cp .env.example .env` is enough to point this test
    // at the local stack; an exported variable still wins over it.
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let Ok(secret) = std::env::var("SURREALDB_AUTH").or_else(|_| std::env::var("SURREAL_AUTH"))
    else {
        println!(
            "roundtrip: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment, so no \
             server to check the types against"
        );
        return;
    };

    // The same resolution the binary uses: `tsukuyomi.toml`, with the environment on top.
    let file =
        tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = scratch_namespace();
    config.database = "kaguya".to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    println!(
        "roundtrip: {} on {}/{}",
        config.url, config.namespace, config.database
    );

    let db = typed::connect(&config).await.expect("a connection");
    // Start from nothing: the schema then has to prove itself on an empty database.
    db.query("REMOVE DATABASE IF EXISTS kaguya;")
        .await
        .expect("removing the scratch database")
        .check()
        .expect("removing the scratch database");
    schema::bootstrap(&db, "kaguya").await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    println!("roundtrip: schema applied: {} files", schema::SCHEMA.len());

    let store = TypedStore::new(db.clone());

    // ---------------------------------------------------------------- surfaces and the loop
    let place = store
        .create(
            Place::TABLE,
            Place {
                id: None,
                address: "discord:#1472633405316268043".to_string(),
                channel: "discord".to_string(),
                kind: PlaceKind::Dm,
                name: Some("Cappy Ishihara (DM)".to_string()),
                description: None,
                at: now(),
            },
        )
        .await
        .expect("a place");
    let place = read_back(&store, place.id.clone().expect("an id"), place).await;

    let person = store
        .create(
            Person::TABLE,
            Person {
                id: None,
                address: "discord:@254542844197470209".to_string(),
                channel: "discord".to_string(),
                name: Some("Cappy Ishihara".to_string()),
                real_name: None,
                bot: Some(false),
                at: now(),
            },
        )
        .await
        .expect("a person");
    let person = read_back(&store, person.id.clone().expect("an id"), person).await;

    // A conversation named by its key, which is what the loop looks it up by.
    let conversation = store
        .create(
            Conversation::TABLE,
            Conversation {
                id: Some(RecordId::new(
                    Conversation::TABLE,
                    RecordIdKey::String("discord:#1472633405316268043".to_string()),
                )),
                key: "discord:#1472633405316268043".to_string(),
                kind: ConversationKind::Dm,
                place: place.id.clone(),
                person: person.id.clone(),
                parent: None,
                title: None,
                entry_count: 0,
                last_entry_at: None,
                read_seq: 0,
                created_at: now(),
                updated_at: now(),
            },
        )
        .await
        .expect("a conversation");
    assert_eq!(
        conversation.id.as_ref().unwrap().key,
        RecordIdKey::String("discord:#1472633405316268043".to_string()),
        "an explicit id is kept"
    );
    let conversation = read_back(
        &store,
        conversation.id.clone().expect("an id"),
        conversation,
    )
    .await;

    let run = store
        .create(
            Run::TABLE,
            Run {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                state: RunState::InFlight,
                open: None, // computed
                checkpoint: Some("{\"turn\":0}".to_string()),
                model: Some("aperture/DeepSeek-V4.1-Flash-1017".to_string()),
                provider: Some("aperture".to_string()),
                turns: 0,
                resumes: 0,
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                cached_input_tokens: 0,
                stop_reason: None,
                error: None,
                started_at: now(),
                updated_at: now(),
                ended_at: None,
            },
        )
        .await
        .expect("a run");
    assert_eq!(
        run.open,
        Some(conversation.id.clone().unwrap()),
        "the database computed `open` from the state"
    );
    let run = read_back(&store, run.id.clone().expect("an id"), run).await;

    // The rule the unique index carries: one run in flight per conversation.
    let second = store
        .create(
            Run::TABLE,
            Run {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                state: RunState::InFlight,
                open: None,
                checkpoint: None,
                model: None,
                provider: None,
                turns: 0,
                resumes: 0,
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                cached_input_tokens: 0,
                stop_reason: None,
                error: None,
                started_at: now(),
                updated_at: now(),
                ended_at: None,
            },
        )
        .await;
    assert!(
        second.is_err(),
        "a second run in flight for one conversation must be refused"
    );
    println!("roundtrip: a second in-flight run was refused, as the unique index says");

    let step = store
        .create(
            Step::TABLE,
            Step {
                id: None,
                run: run.id.clone().unwrap(),
                conversation: conversation.id.clone().unwrap(),
                turn: 0,
                provider: "aperture".to_string(),
                model: "aperture/DeepSeek-V4.1-Flash-1017".to_string(),
                input_tokens: 1234,
                output_tokens: 56,
                total_tokens: 1290,
                cached_input_tokens: 1000,
                stop_reason: Some("tool_use".to_string()),
                latency_ms: Some(812),
                request_messages: 7,
                tools_offered: 12,
                raw_request: Some(object(&[("model", Value::from_t("x".to_string()))])),
                raw_response: Some(object(&[("id", Value::from_t("resp_1".to_string()))])),
                error: None,
                at: now(),
                ended_at: None,
            },
        )
        .await
        .expect("a step");
    let step = read_back(&store, step.id.clone().expect("an id"), step).await;

    let entry = store
        .create(
            Entry::TABLE,
            Entry {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                run: run.id.clone(),
                step: None,
                seq: 0,
                role: EntryRole::User,
                text: Some("please check the laundry for tomorrow".to_string()),
                content: vec![object(&[("type", Value::from_t("text".to_string()))])],
                extra: None,
                message_id: Some("1472633405316268999".to_string()),
                sender: person.id.clone(),
                at: now(),
            },
        )
        .await
        .expect("an entry");
    let entry = read_back(&store, entry.id.clone().expect("an id"), entry).await;

    let assistant_row = store
        .create(
            Entry::TABLE,
            Entry {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                run: run.id.clone(),
                step: step.id.clone(),
                seq: 1,
                role: EntryRole::Assistant,
                text: Some(String::new()),
                content: vec![object(&[
                    ("type", Value::from_t("tool_call".to_string())),
                    ("id", Value::from_t("call_1".to_string())),
                    ("name", Value::from_t("laundry_forecast".to_string())),
                ])],
                extra: Some(object(&[("stop", Value::from_t("tool_use".to_string()))])),
                message_id: None,
                sender: None,
                at: now(),
            },
        )
        .await
        .expect("an assistant entry");
    let _assistant = read_back(
        &store,
        assistant_row.id.clone().expect("an id"),
        assistant_row,
    )
    .await;

    // The same arrival twice is one row: `(conversation, message_id)` is the dedupe key, and
    // NONE — what the loop writes — never collides with itself.
    let mut redelivered = entry.clone();
    redelivered.id = None;
    redelivered.seq = 7;
    assert!(
        store.create(Entry::TABLE, redelivered).await.is_err(),
        "a second entry with the same message_id in one conversation was accepted"
    );

    let call = store
        .create(
            ToolCall::TABLE,
            ToolCall {
                id: None,
                step: step.id.clone().unwrap(),
                run: run.id.clone().unwrap(),
                position: 0,
                host: "yachiyo.tool-host".to_string(),
                name: "laundry_forecast".to_string(),
                arguments: object(&[("days", Value::from_t(1i64))]),
                result: Some(object(&[("dry", Value::from_t("tomorrow".to_string()))])),
                result_text: Some("{\"dry\":\"tomorrow\"}".to_string()),
                ok: true,
                error: None,
                malformed: false,
                duration_ms: Some(2300),
                at: now(),
                ended_at: None,
            },
        )
        .await
        .expect("a tool call");
    let call = read_back(&store, call.id.clone().expect("an id"), call).await;

    // ---------------------------------------------------------------- orchestration
    let wake = store
        .create(
            Wake::TABLE,
            Wake {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                reason: WakeReason::Mention,
                trigger: entry.id.clone(),
                place: place.id.clone(),
                person: person.id.clone(),
                text: "new message from Cappy".to_string(),
                raw: Some(object(&[(
                    "platform",
                    Value::from_t("discord".to_string()),
                )])),
                state: WakeState::Done,
                run: run.id.clone(),
                at: now(),
                finished_at: None,
            },
        )
        .await
        .expect("a wake");
    let wake = read_back(&store, wake.id.clone().expect("an id"), wake).await;

    let child = store
        .create(
            Child::TABLE,
            Child {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                brief: "draft the storage schema".to_string(),
                profile: Some("coder".to_string()),
                model: "magpie/aperture/DeepSeek-V4.1-Flash-1017".to_string(),
                provider: "magpie".to_string(),
                state: ChildState::Done,
                outcome: Some(ChildOutcome::Answered),
                result: Some("done, sir".to_string()),
                error: None,
                started_at: now(),
                ended_at: Some(now()),
            },
        )
        .await
        .expect("a child");
    let child = read_back(&store, child.id.clone().expect("an id"), child).await;

    let spawned = store
        .relate(
            Spawned::TABLE,
            conversation.id.clone().unwrap(),
            child.id.clone().unwrap(),
            Spawned {
                id: None,
                r#in: conversation.id.clone().unwrap(),
                r#out: child.id.clone().unwrap(),
                at: now(),
            },
        )
        .await
        .expect("a spawned edge");
    println!(
        "roundtrip: edge {} -> {} -> {}",
        spawned.r#in.to_sql(),
        Spawned::TABLE,
        spawned.r#out.to_sql()
    );

    let routine = store
        .create(
            Routine::TABLE,
            Routine {
                id: None,
                name: "board-queue-sync".to_string(),
                every_ms: None,
                cron: Some("0 2 * * *".to_string()),
                tz: Some("Asia/Tokyo".to_string()),
                note: None,
                brief: None,
                kind: Some("run".to_string()),
                profile: None,
                enabled: true,
                place: Some("discord:#123".to_string()),
                command: Some("/opt/tsukuyomi/queue-sync.sh".to_string()),
                timeout_ms: 300_000,
                next_at: Some(now()),
                failing: false,
                created_at: now(),
            },
        )
        .await
        .expect("a routine");
    let routine = read_back(&store, routine.id.clone().expect("an id"), routine).await;

    let firing = store
        .create(
            RoutineRun::TABLE,
            RoutineRun {
                id: None,
                routine: routine.id.clone().unwrap(),
                result: RoutineRunResult::Child,
                exit_code: None,
                output: Some("started c626".to_string()),
                child: child.id.clone(),
                wake: None,
                started_at: now(),
                ended_at: Some(now()),
            },
        )
        .await
        .expect("a routine run");
    let _firing = read_back(&store, firing.id.clone().expect("an id"), firing).await;

    let timer = store
        .create(
            Timer::TABLE,
            Timer {
                id: None,
                conversation: conversation.id.clone().unwrap(),
                due_at: now(),
                note: Some("check the build".to_string()),
                state: TimerState::Armed,
                set_by: TimerSetBy::Agent,
                source: Some("schema-draft".to_string()),
                request_id: Some("typetest-1".to_string()),
                routine: None,
                child: None,
                wake: None,
                created_at: now(),
                fired_at: None,
            },
        )
        .await
        .expect("a timer");
    read_back(&store, timer.id.clone().expect("an id"), timer).await;

    // ---------------------------------------------------------------- the tracer
    let trace = store
        .create(
            Trace::TABLE,
            Trace {
                id: None,
                trace_id: "01e28049e9e0be14c95bb43eb86afcab".to_string(),
                name: "wake".to_string(),
                conversation: conversation.id.clone(),
                run: run.id.clone(),
                wake: wake.id.clone(),
                root: None,
                status: SpanStatus::Ok,
                attributes: object(&[("reason", Value::from_t("mention".to_string()))]),
                started_at: now(),
                ended_at: Some(now()),
            },
        )
        .await
        .expect("a trace");
    let trace = read_back(&store, trace.id.clone().expect("an id"), trace).await;

    let root = store
        .create(
            Span::TABLE,
            Span {
                id: None,
                span_id: "0000d9f7756baef5".to_string(),
                trace: trace.id.clone().unwrap(),
                parent: None,
                name: "pi.durable.phase".to_string(),
                conversation: conversation.id.clone(),
                status: SpanStatus::Ok,
                error: None,
                attributes: object(&[("phase", Value::from_t("tools".to_string()))]),
                links: Vec::new(),
                start_at: now(),
                end_at: None,
            },
        )
        .await
        .expect("a span");
    let root = read_back(&store, root.id.clone().expect("an id"), root).await;

    let child_span = store
        .create(
            Span::TABLE,
            Span {
                id: None,
                span_id: "0000d9f7756baef6".to_string(),
                trace: trace.id.clone().unwrap(),
                parent: root.id.clone(),
                name: "model.call".to_string(),
                conversation: conversation.id.clone(),
                status: SpanStatus::Error,
                error: Some("the provider timed out".to_string()),
                attributes: object(&[("model", Value::from_t("aperture/x".to_string()))]),
                // A span links to other spans, not to a tool call: `span.links` is
                // `array<record<span>>` and the server refuses anything else. See
                // docs/storage.md, "What the types found".
                links: vec![root.id.clone().unwrap()],
                start_at: now(),
                end_at: Some(now()),
            },
        )
        .await
        .expect("a child span");
    let child_span = read_back(&store, child_span.id.clone().expect("an id"), child_span).await;
    assert_eq!(
        child_span.links.len(),
        1,
        "a link is a record, and it stays one"
    );
    println!(
        "roundtrip: tool call {} round-tripped; span links to {}",
        call.name,
        child_span.links[0].to_sql()
    );

    // ---------------------------------------------------------------- knowledge
    let memory = store
        .create(
            Memory::TABLE,
            Memory {
                id: None,
                text: "Cappy prefers the Rust SDK with real types over stringly-typed queries"
                    .to_string(),
                kind: MemoryKind::Preference,
                quoted: false,
                at: now(),
                superseded_by: None,
            },
        )
        .await
        .expect("a memory");
    let memory = read_back(&store, memory.id.clone().expect("an id"), memory).await;

    store
        .relate(
            About::TABLE,
            memory.id.clone().unwrap(),
            person.id.clone().unwrap(),
            About {
                id: None,
                r#in: memory.id.clone().unwrap(),
                r#out: person.id.clone().unwrap(),
                at: now(),
            },
        )
        .await
        .expect("an about edge");
    store
        .relate(
            Cited::TABLE,
            memory.id.clone().unwrap(),
            entry.id.clone().unwrap(),
            Cited {
                id: None,
                r#in: memory.id.clone().unwrap(),
                r#out: entry.id.clone().unwrap(),
                at: now(),
            },
        )
        .await
        .expect("a cited edge");

    let artifact = store
        .create(
            Artifact::TABLE,
            Artifact {
                id: None,
                name: Some("plan.md".to_string()),
                content_type: Some("text/markdown".to_string()),
                size: 1200,
                sha256: "deadbeef".to_string(),
                about: Some("a plan".to_string()),
                source: Some("discord:#1472633405316268043/1579891869838610633".to_string()),
                by: Some("discord:@you".to_string()),
                visibility: tsukuyomi_store::model::ArtifactVisibility::Unlisted,
                text: Some("# plan for the laundry forecast".to_string()),
                at: now(),
            },
        )
        .await
        .expect("an artifact");
    let artifact = read_back(&store, artifact.id.clone().expect("an id"), artifact).await;

    store
        .relate(
            Carried::TABLE,
            entry.id.clone().unwrap(),
            artifact.id.clone().unwrap(),
            Carried {
                id: None,
                r#in: entry.id.clone().unwrap(),
                r#out: artifact.id.clone().unwrap(),
                at: now(),
            },
        )
        .await
        .expect("a carried edge");

    let mut vector = vec![0.0f64; Embedding::DIMENSION];
    vector[0] = 1.0;
    let embedding = store
        .create(
            Embedding::TABLE,
            Embedding {
                id: Some(RecordId::new(
                    Embedding::TABLE,
                    RecordIdKey::String("typetest-memory".to_string()),
                )),
                source: memory.id.clone().unwrap(),
                column: "text".to_string(),
                kind: String::new(), // computed
                document: "{\"source\":\"memory:typetest\"}".to_string(),
                embedded_text: memory.text.clone(),
                embedding: vector,
                model: "embed.qwen3".to_string(),
                hash: "sha256-of-the-text".to_string(),
                at: now(),
            },
        )
        .await
        .expect("an embedding");
    assert_eq!(
        embedding.kind, "memory",
        "the database computed `kind` from `source`"
    );
    let embedding = read_back(&store, embedding.id.clone().expect("an id"), embedding).await;
    println!(
        "roundtrip: embedding is {} dimensions, source {}",
        embedding.embedding.len(),
        embedding.source.to_sql()
    );

    // ---------------------------------------------------------------- the queries it exists for
    let in_flight: Vec<Run> = store.all(Run::TABLE).await.unwrap();
    assert_eq!(in_flight.len(), 1, "the refused second run left no row");

    let mut rows = db
        .query("SELECT * FROM entry WHERE conversation = $c ORDER BY seq;")
        .bind(("c", conversation.id.clone().unwrap()))
        .await
        .expect("the transcript query");
    let transcript: Vec<Entry> = rows.take(0).expect("the transcript");
    assert_eq!(transcript.len(), 2, "two entries, in order");
    assert_eq!(transcript[0].seq, 0);
    assert_eq!(transcript[1].role, EntryRole::Assistant);

    // The edge traversals, as the schema is meant to be read.
    let mut rows = db
        .query("SELECT VALUE ->spawned->child.result FROM $c;")
        .bind(("c", conversation.id.clone().unwrap()))
        .await
        .expect("the spawned traversal");
    let results: Vec<Value> = rows.take(0).expect("the traversal result");
    println!("roundtrip: conversation -> spawned -> child: {results:?}");
    assert!(!results.is_empty(), "the spawned edge is traversable");

    // ---------------------------------------------------------------- drift
    //
    // Two shapes that disagree with the migrations. Both must fail, and the first must say
    // which field it could not find: that is the whole reason these types exist.
    #[derive(SurrealValue, Debug)]
    struct EntryWithARenamedColumn {
        seq: i64,
        text_that_was_renamed: String,
    }

    let drifted: Result<Option<EntryWithARenamedColumn>, _> =
        store.select(entry.id.clone().unwrap()).await;
    let error = format!("{}", drifted.expect_err("a renamed column must not decode"));
    assert!(
        error.contains("text_that_was_renamed"),
        "the failure should name the field: {error}"
    );
    println!("roundtrip: drift, renamed column: {error}");

    #[derive(SurrealValue, Debug)]
    struct EntryWithARetypedColumn {
        seq: Datetime,
    }

    let retyped: Result<Option<EntryWithARetypedColumn>, _> =
        store.select(entry.id.clone().unwrap()).await;
    let error = format!("{}", retyped.expect_err("a retyped column must not decode"));
    println!("roundtrip: drift, retyped column: {error}");

    // An enum value the DDL does not allow is a decode error too, not a silent fallback:
    // this is what keeps a state machine's states and its column's union the same set.
    let unknown_state = RunState::from_value(Value::from_t("nonsense".to_string()));
    let error = format!(
        "{}",
        unknown_state.expect_err("an unknown state must not decode")
    );
    println!("roundtrip: drift, unknown state: {error}");

    println!("roundtrip: every table written and read back, drift refused");
}

/// Read a row back by the id the server gave it, and compare it with what was written.
///
/// One function for every table, and the comparison is exact: a column the server coerced,
/// re-defaulted or renamed comes back different and fails here.
async fn read_back<C, T>(store: &TypedStore<C>, id: RecordId, made: T) -> T
where
    C: surrealdb::Connection,
    T: SurrealValue + std::fmt::Debug + PartialEq,
{
    let read: Option<T> = store
        .select(id.clone())
        .await
        .unwrap_or_else(|error| panic!("reading back {}: {error}", id.to_sql()));
    let read = read.unwrap_or_else(|| panic!("{} was written but does not read back", id.to_sql()));
    assert_eq!(
        read,
        made,
        "{} did not survive the round trip: what was written and what was read differ",
        id.to_sql()
    );
    read
}
