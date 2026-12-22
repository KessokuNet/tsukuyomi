//! The memory tools against the live server: remember, recall across `memory` and a table the
//! bot made and indexed, forget, and `memory_sql`'s answer, on the real schema.
//!
//! Prints `memory: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use rig_core::completion::CompletionRequest;
use serde_json::{Value, json};
use tokio::sync::Notify;
use tsukuyomi::agent::Agent;
use tsukuyomi::channels::{Hub, Message};
use tsukuyomi::embed::{Embed, catch_up};
use tsukuyomi::extract::Extractor;
use tsukuyomi::memory::MemoryTools;
use tsukuyomi::recall::Recall;
use tsukuyomi::schema;
use tsukuyomi_core::{FileRunStore, ToolDef, ToolHost};
use tsukuyomi_store::{DIMENSIONS, Memories, SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";
const DATABASE: &str = "memory_tools";

fn address() -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file =
        tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = DATABASE.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// No other tools: the memory's are the ones under test.
struct Nothing;

#[async_trait]
impl ToolHost for Nothing {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }
    async fn execute(&self, name: &str, _: &Value) -> tsukuyomi_core::Result<Value> {
        Err(tsukuyomi_core::Error::Tool(format!("no tool {name}")))
    }
}

async fn said(tools: &MemoryTools, name: &str, arguments: Value) -> String {
    match tools.execute(name, &arguments).await {
        Ok(Value::String(text)) => text,
        Ok(other) => other.to_string(),
        Err(error) => panic!("{name} failed: {error}"),
    }
}

#[tokio::test]
async fn a_fact_and_a_table_of_the_bots_own_are_recalled_together() {
    let Some(config) = address() else {
        println!("memory: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    println!("memory: {} on {NAMESPACE}/{DATABASE}", config.url);

    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {DATABASE};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, DATABASE).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let memories = Memories::new(SurrealRunStore::new(config), Duration::from_secs(10));
    let tools = MemoryTools::new(memories, Arc::new(Nothing));
    let names: Vec<String> = tools
        .definitions()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    assert_eq!(names, ["recall", "remember", "forget", "memory_sql"]);

    // A fact, about a person the database has not met yet.
    let kept = said(
        &tools,
        "remember",
        json!({
            "text": "Cappy deploys from the release branch, never from main.",
            "kind": "preference",
            "about": "discord:@254542844197470209"
        }),
    )
    .await;
    assert!(kept.starts_with("Kept as memory:"), "{kept}");
    let id = kept
        .trim_start_matches("Kept as ")
        .trim_end_matches('.')
        .to_string();
    let again = said(
        &tools,
        "remember",
        json!({ "text": "Cappy deploys from the release branch, never from main." }),
    )
    .await;
    assert_eq!(
        again,
        format!("Already kept as {id}; nothing was kept twice.")
    );

    // A table of the bot's own, made by writing to it and indexed so recall finds it.
    let made = said(
        &tools,
        "memory_sql",
        json!({
            "query": "CREATE host:mercury CONTENT { name: $name, text: $text }; \
                      DEFINE INDEX host_text ON host FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25;",
            "params": { "name": "mercury", "text": "The deploy host, rebooted on Fridays." }
        }),
    )
    .await;
    assert!(made.starts_with("[1] [{"), "{made}");
    assert!(!made.contains("ERR"), "{made}");

    let found = said(
        &tools,
        "recall",
        json!({ "query": "where do we deploy from?" }),
    )
    .await;
    assert!(found.contains(&id), "the fact: {found}");
    assert!(
        found.contains("host:mercury"),
        "the bot's own table: {found}"
    );

    let theirs = said(
        &tools,
        "recall",
        json!({ "query": "deploy", "about": "discord:@254542844197470209" }),
    )
    .await;
    assert!(
        theirs.contains(&id) && !theirs.contains("host:mercury"),
        "{theirs}"
    );
    let nobody = said(
        &tools,
        "recall",
        json!({ "query": "deploy", "about": "discord:@1" }),
    )
    .await;
    assert!(nobody.starts_with("Your memory has nothing"), "{nobody}");

    // A failing statement is said, and the ones around it still answer.
    let mixed = said(
        &tools,
        "memory_sql",
        json!({ "query": "RETURN 1; THROW 'no'; RETURN 2;" }),
    )
    .await;
    assert!(mixed.starts_with("[1] 1\n[2] ERR:"), "{mixed}");
    assert!(mixed.ends_with("[3] 2"), "{mixed}");

    assert_eq!(
        said(&tools, "forget", json!({ "id": id })).await,
        format!("Forgot {id}.")
    );
    let gone = said(&tools, "forget", json!({ "id": id })).await;
    assert!(gone.starts_with("There is no"), "{gone}");
    let after = said(&tools, "recall", json!({ "query": "release branch" })).await;
    assert!(!after.contains(&id), "{after}");
    let links = said(
        &tools,
        "memory_sql",
        json!({ "query": "SELECT * FROM about;" }),
    )
    .await;
    assert_eq!(links, "[]", "the fact's links went with it");
}

/// Words to vectors by meaning, as far as a test needs it: synonyms share a dimension, every
/// other word gets one of its own.
struct Synonyms;

#[async_trait]
impl Embed for Synonyms {
    fn model(&self) -> &str {
        "test/synonyms"
    }

    /// The question as its own words, with no instruction prefix: the prefix is a
    /// qwen instruction, and here its words would only hash into dimensions and
    /// dilute every similarity the test is built on.
    async fn query(&self, question: &str) -> tsukuyomi_core::Result<Vec<f32>> {
        let mut vectors = self.documents(vec![question.to_string()]).await?;
        vectors
            .pop()
            .ok_or_else(|| tsukuyomi_core::Error::Tool("no vector".into()))
    }

    async fn documents(&self, texts: Vec<String>) -> tsukuyomi_core::Result<Vec<Vec<f32>>> {
        const SAME: &[&[&str]] = &[
            &["deploy", "deploys", "ship", "ships", "shipped"],
            &["server", "host", "machine"],
            &["cat", "cats", "kitten", "kittens"],
        ];
        Ok(texts
            .iter()
            .map(|text| {
                let mut vector = vec![0.0_f32; DIMENSIONS];
                vector[DIMENSIONS - 1] = 0.01;
                for word in text
                    .split(|c: char| !c.is_alphanumeric())
                    .map(str::to_lowercase)
                    .filter(|word| word.len() > 2)
                {
                    let dimension = SAME
                        .iter()
                        .position(|same| same.contains(&word.as_str()))
                        .unwrap_or_else(|| {
                            8 + word.bytes().fold(0usize, |h, b| h * 31 + b as usize) % 1000
                        });
                    vector[dimension] += 1.0;
                }
                vector
            })
            .collect())
    }
}

#[tokio::test]
async fn recall_finds_by_meaning_what_shares_no_word_with_the_question() {
    let Some(mut config) = address() else {
        println!("memory vectors: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    let database = "memory_vectors";
    config.database = database.to_string();
    println!("memory vectors: {} on {NAMESPACE}/{database}", config.url);

    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let memories = Memories::new(SurrealRunStore::new(config), Duration::from_secs(10));
    let embedder: Arc<dyn Embed> = Arc::new(Synonyms);
    let tools = MemoryTools::new(memories.clone(), Arc::new(Nothing))
        .with_embedder(Arc::clone(&embedder), Arc::new(Notify::new()));

    let kept = said(
        &tools,
        "remember",
        json!({ "text": "Builds are shipped to the mercury machine." }),
    )
    .await;
    let id = kept
        .trim_start_matches("Kept as ")
        .trim_end_matches('.')
        .to_string();
    // A table of the bot's own with no fulltext index: only its vector can find it.
    let made = said(
        &tools,
        "memory_sql",
        json!({ "query": "CREATE note:naps CONTENT { text: 'Kittens sleep in cardboard boxes.' };" }),
    )
    .await;
    assert!(!made.contains("ERR"), "{made}");
    // What someone said in a conversation, and a tool's output that is not embedded.
    let wrote = said(
        &tools,
        "memory_sql",
        json!({ "query": "CREATE conversation:c CONTENT { key: 'test:c', kind: 'channel' }; \
                          CREATE entry:said CONTENT { conversation: conversation:c, seq: 0, role: 'user', text: 'my cat knocks things off the desk' }; \
                          CREATE entry:tool CONTENT { conversation: conversation:c, seq: 1, role: 'tool', text: 'cat: no such file' };" }),
    )
    .await;
    assert!(!wrote.contains("ERR"), "{wrote}");

    let (embedded, latest) = catch_up(&memories, embedder.as_ref(), None)
        .await
        .expect("the sweep");
    assert_eq!(embedded, 3, "the fact, the note and the user's words");
    assert!(latest.is_some(), "the entry's time is the next watermark");
    let (again, _) = catch_up(&memories, embedder.as_ref(), None)
        .await
        .expect("the sweep");
    assert_eq!(again, 0, "an unchanged text is not embedded twice");

    // A changed text is stale, and only it is embedded again.
    said(
        &tools,
        "memory_sql",
        json!({ "query": "UPDATE note:naps SET text = 'Kittens nap in cardboard boxes.';" }),
    )
    .await;
    // Until the sweep re-embeds it, the changed note's vector is stale: its hash no
    // longer matches its text, so recall does not serve it on that vector's say-so
    // (it has no word index to fall back on). The unchanged entry's vector is fresh.
    let stale = said(&tools, "recall", json!({ "query": "kitten" })).await;
    assert!(!stale.contains("note:naps"), "a stale vector is not served: {stale}");
    assert!(stale.contains("entry:said"), "{stale}");
    let (changed, _) = catch_up(&memories, embedder.as_ref(), latest)
        .await
        .expect("the sweep");
    assert_eq!(changed, 1);

    let found = said(
        &tools,
        "recall",
        json!({ "query": "which server do we deploy on?" }),
    )
    .await;
    assert!(
        found
            .lines()
            .next()
            .is_some_and(|first| first.contains(&id)),
        "the fact first, by meaning: {found}"
    );
    let pets = said(&tools, "recall", json!({ "query": "kitten" })).await;
    assert!(
        pets.contains("note:naps"),
        "an unindexed table, by meaning: {pets}"
    );
    assert!(
        pets.contains("entry:said"),
        "the transcript, by meaning: {pets}"
    );
    assert!(
        !pets.contains("entry:tool"),
        "a tool's output is not embedded: {pets}"
    );
    // Every line carries the score the store ranked it by.
    for line in pets.lines() {
        assert!(line.starts_with("- 0."), "score first: {line}");
    }
    // And a second identical recall says how often this one has returned them: the
    // stale check and the first `pets` already returned the entry once, the note
    // once (the stale check did not return it).
    let again_pets = said(&tools, "recall", json!({ "query": "kitten" })).await;
    assert!(again_pets.contains("(1×)"), "hit counts: {again_pets}");

    // A deleted record's vector goes on the next prune.
    said(
        &tools,
        "memory_sql",
        json!({ "query": "DELETE note:naps;" }),
    )
    .await;
    let gone = said(&tools, "recall", json!({ "query": "kitten" })).await;
    assert!(!gone.contains("note:naps"), "{gone}");
    assert_eq!(memories.prune_vectors().await.expect("the prune"), 1);
}

#[tokio::test]
async fn a_verdict_is_kept_per_message_and_read_back() {
    const VERDICTS: &str = "verdicts";
    let Some(mut config) = address() else {
        println!("verdicts: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return;
    };
    config.database = VERDICTS.to_string();
    println!("verdicts: {} on {NAMESPACE}/{VERDICTS}", config.url);

    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {VERDICTS};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, VERDICTS).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let memories = Memories::new(SurrealRunStore::new(config), Duration::from_secs(10));
    let messages = vec!["discord:#1/2".to_string(), "discord:#1/3".to_string()];
    assert_eq!(
        memories.verdicts("discord:#1", &messages).await.unwrap(),
        vec![None, None]
    );
    let kept = tsukuyomi_store::verdict::Kept {
        related: 0.25,
        respond: 0.75,
        model: "main".into(),
    };
    memories
        .keep_verdicts("discord:#1", &messages[..1], &kept)
        .await
        .unwrap();
    assert_eq!(
        memories.verdicts("discord:#1", &messages).await.unwrap(),
        vec![Some(kept.clone()), None]
    );
    // Another conversation's message of the same id is its own.
    assert_eq!(
        memories
            .verdicts("discord:#9", &messages[..1])
            .await
            .unwrap(),
        vec![None]
    );
}

/// The live store, its scratch database made and on the schema. `None` when there is no
/// `SURREALDB_AUTH`, with the reason printed: a skip is not a pass.
async fn live(database: &str, note: &str) -> Option<Memories> {
    let Some(mut config) = address() else {
        println!("{note}: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    config.database = database.to_string();
    println!("{note}: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");
    Some(Memories::new(
        SurrealRunStore::new(config),
        Duration::from_secs(10),
    ))
}

/// Answers with `answer`, and remembers what it was asked: whether the answer was
/// constrained by a schema, and the documents the request carried.
struct Scripted {
    answer: String,
    schema: AtomicBool,
    documents: Mutex<Vec<String>>,
}

impl Scripted {
    fn new(answer: &str) -> Self {
        Self {
            answer: answer.to_string(),
            schema: AtomicBool::new(false),
            documents: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl tsukuyomi_core::Model for Scripted {
    async fn complete(
        &self,
        request: CompletionRequest,
    ) -> tsukuyomi_core::Result<tsukuyomi_core::ModelReply> {
        self.schema
            .store(request.output_schema.is_some(), Ordering::Relaxed);
        self.documents
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend(
                request
                    .documents
                    .iter()
                    .map(|document| document.text.clone()),
            );
        Ok(tsukuyomi_core::ModelReply::text(self.answer.clone()))
    }
}

#[tokio::test]
async fn a_turn_is_given_what_bears_on_its_batch() {
    const AUTO: &str = "auto_recall";
    let Some(memories) = live(AUTO, "auto recall").await else {
        return;
    };
    memories
        .remember(
            "Cappy deploys from the release branch, never from main.",
            "preference",
            false,
            None,
        )
        .await
        .expect("a fact");

    let recall = Recall::new(memories.clone(), None);
    let context = tsukuyomi::channels::ContextId::from("discord:#1");
    let batch = [Message::say(
        "can we ship the deploy from the release branch?",
    )];
    // Stale-while-revalidate: the first turn in a context goes without a section and
    // kicks off the fill, so a later turn has one. Poll the cached read (letting the
    // background refresh run) until the fill lands.
    assert_eq!(
        recall.section(&context, &batch),
        None,
        "a first turn is a miss"
    );
    let mut section = None;
    // Bounded by time, not by a yield count: the fill is a spawned task doing a
    // store round trip, and how many scheduler turns that takes is not a number
    // a test can know (the first live CI run exhausted a fixed 1,000-yield loop).
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if let Some(section_) = recall.section(&context, &batch) {
            section = Some(section_);
            break;
        }
        tokio::task::yield_now().await;
    }
    let section = section.expect("the background fill landed");
    assert!(section.contains("[memory]"), "{section}");
    assert!(section.contains("release branch"), "{section}");
    // A batch with nothing to be about asks nothing, cached section or not.
    assert_eq!(recall.section(&context, &[Message::say("ok")]), None);

    // And the turn's prompt carries it: the section is a document rig places after the
    // preamble.
    let scratch = tempfile::tempdir().expect("a scratch directory");
    let model = Arc::new(Scripted::new("on it"));
    let agent = Agent::new(
        Arc::clone(&model) as Arc<dyn tsukuyomi_core::Model>,
        Arc::new(Nothing),
        Arc::new(FileRunStore::new(scratch.path().join("store"))),
        rig_agent::run::RunSpec::default(),
    )
    .await
    .expect("the host answers with its catalogue")
    .with_recall(recall);
    let hub = Hub::new(agent);
    let asked = hub
        .ask(
            "discord:#1",
            Message::say("can we ship the deploy from the release branch?"),
        )
        .await
        .expect("a fresh hub accepts");
    tokio::time::timeout(Duration::from_secs(10), asked)
        .await
        .expect("a turn should have finished")
        .expect("the context is still there")
        .expect("the turn succeeded");
    let documents = model
        .documents
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(documents.len(), 1, "{documents:?}");
    assert!(documents[0].contains("release branch"), "{documents:?}");
    hub.shutdown().await;
}

#[tokio::test]
async fn the_extraction_pass_files_what_the_turn_said() {
    const EXTRACT: &str = "extraction";
    let Some(memories) = live(EXTRACT, "extraction").await else {
        return;
    };
    let model = Arc::new(Scripted::new(
        r#"{"facts":[{"text":"Cappy deploys from the release branch, never from main.","kind":"preference","about":null,"quoted":false}]}"#,
    ));
    let extractor = Extractor::new(
        Arc::clone(&model) as Arc<dyn tsukuyomi_core::Model>,
        memories.clone(),
        None,
        "test/scripted".into(),
    );
    let kept = extractor
        .run(
            "discord:#1",
            "[user] we only ever deploy from the release branch\n[assistant] noted.",
        )
        .await
        .expect("the pass");
    assert_eq!(kept, 1, "the fact the reply did not save");
    assert!(
        model.schema.load(Ordering::Relaxed),
        "the answer is constrained by the schema"
    );
    let hits = memories
        .recall("What do we deploy from?", None, 5, None)
        .await
        .expect("a search");
    assert!(
        hits.iter().any(|hit| hit.text.contains("release branch")),
        "{hits:?}"
    );
}

#[tokio::test]
async fn a_turn_is_given_what_the_bot_knows_not_the_conversation_log() {
    const KNOWN: &str = "recall_known";
    let Some(memories) = live(KNOWN, "recall of what is known").await else {
        return;
    };
    memories
        .remember(
            "Cappy deploys from the release branch, never from main.",
            "preference",
            false,
            None,
        )
        .await
        .expect("a fact");
    // A line of some conversation, with the vector the sweep would have made of it. The
    // question is that same vector, so it is the nearest thing in the store.
    let vector: Vec<f32> = vec![0.01; DIMENSIONS];
    let made = memories
        .sql(
            "CREATE conversation:test SET key = 'discord:#test';\n\
             CREATE entry:test SET conversation = conversation:test, seq = 0, \
               role = 'user', text = 'the release branch is a secret handshake';\n\
             CREATE embedding CONTENT { source: entry:test, column: 'text', \
               document: '{}', embedded_text: 'the release branch is a secret handshake', \
               embedding: $v, hash: crypto::sha256('the release branch is a secret handshake'), model: 'test' };",
            &[("v".to_string(), json!(vector))],
        )
        .await
        .expect("the rows");
    for answer in &made {
        assert!(answer.ok(), "a row was refused: {}", answer.result);
    }

    // The bot asking searches the log: it may want what was said.
    let on_log = memories
        .recall(
            "the release branch is a secret handshake",
            None,
            6,
            Some(&vector),
        )
        .await
        .expect("a search");
    assert!(
        on_log.iter().any(|hit| hit.id == "entry:test"),
        "the log is the bot's to search: {on_log:?}"
    );

    // A turn does not: what it is given is what the bot knows.
    let known = memories
        .recall_known(
            "the release branch is a secret handshake",
            None,
            6,
            Some(&vector),
        )
        .await
        .expect("a search");
    assert!(
        !known.iter().any(|hit| hit.id == "entry:test"),
        "a conversation line must not be pushed into a turn: {known:?}"
    );
    assert!(
        known.iter().any(|hit| hit.text.contains("release branch")),
        "the memory is what a turn is given: {known:?}"
    );
}

#[tokio::test]
async fn a_stale_vector_falls_back_to_words_and_counts_its_answers() {
    const FRESH: &str = "recall_freshness";
    let Some(memories) = live(FRESH, "recall freshness").await else {
        return;
    };
    let embedder: Arc<dyn Embed> = Arc::new(Synonyms);
    let kept = memories
        .remember("The giraffe enclosure opens at dawn.", "fact", false, None)
        .await
        .expect("a fact");
    let id = kept.id;
    let (embedded, _) = catch_up(&memories, embedder.as_ref(), None)
        .await
        .expect("the sweep");
    assert_eq!(embedded, 1);
    let question = embedder.query("giraffe").await.expect("a vector");
    let fresh = memories
        .recall("giraffe", None, 5, Some(&question))
        .await
        .expect("a search");
    let hit = fresh
        .iter()
        .find(|hit| hit.id == id)
        .unwrap_or_else(|| panic!("the fact: {fresh:?}"));
    assert!(hit.vector.is_some(), "fresh vector: {hit:?}");
    assert_eq!(hit.hits, 0, "never recalled before: {hit:?}");

    // The text changes and the sweep has not run: the kept vector is stale, so it
    // is not served — but the row's words as they stand still find it, under its
    // new text, with no vector signal counted.
    memories
        .sql(
            "UPDATE memory SET text = 'The giraffe enclosure moved to the north field.';",
            &[],
        )
        .await
        .expect("the change");
    let stale = memories
        .recall("giraffe", None, 5, Some(&question))
        .await
        .expect("a search");
    let hit = stale
        .iter()
        .find(|hit| hit.id == id)
        .unwrap_or_else(|| panic!("found by its words: {stale:?}"));
    assert!(hit.text.contains("north field"), "the words as they stand: {hit:?}");
    assert!(hit.bm25.is_some(), "by words: {hit:?}");
    assert_eq!(hit.vector, None, "a stale vector counts for nothing: {hit:?}");
    assert_eq!(hit.hits, 1, "the recall above returned it: {hit:?}");

    // Re-embedded, the vector is fresh again — and a vector orthogonal to everything
    // in the store, matching no word, is below the floor: nearest is not an answer.
    let (embedded, _) = catch_up(&memories, embedder.as_ref(), None)
        .await
        .expect("the sweep");
    assert_eq!(embedded, 1, "only the changed text");
    let mut orthogonal = vec![0.0_f32; DIMENSIONS];
    orthogonal[2] = 1.0;
    let noise = memories
        .recall("xylophone", None, 5, Some(&orthogonal))
        .await
        .expect("a search");
    assert!(noise.is_empty(), "below the floor: {noise:?}");
}
