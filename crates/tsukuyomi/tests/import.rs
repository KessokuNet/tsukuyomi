//! The first slice of the legacy import, against the live server: what a slice of the export
//! becomes, that a second run writes nothing, and that what was written reads back through the
//! store's transcript reader.
//!
//! Prints `import: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass.

use std::path::PathBuf;

use tsukuyomi_core::RunStore;
use tsukuyomi::schema;
use tsukuyomi_store::import::{self, Options};
use tsukuyomi_store::sweep::Sweep;
use tsukuyomi_store::{SurrealConfig, SurrealRunStore, typed};

const NAMESPACE: &str = "tsukuyomi_typetest";

fn address(database: &str) -> Option<SurrealConfig> {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let secret = std::env::var("SURREALDB_AUTH")
        .or_else(|_| std::env::var("SURREAL_AUTH"))
        .ok()?;
    let file = tsukuyomi::config::Config::load().expect("the configuration file, when there is one");
    let mut config = file.store().expect("a store configuration");
    config.namespace = NAMESPACE.to_string();
    config.database = database.to_string();
    config.auth = tsukuyomi_store::Auth::from_secret(&secret);
    Some(config)
}

/// A slice shaped like the real export, down to the two quote styles and a backticked id.
const SLICE: &str = r#"-- TABLE DATA: pots_gw_messages
INSERT [ { id: pots_gw_messages:`a2a:one/1`, at: 1796810687495, channel: 'a2a', from_me: 0, person: 'a2a:@alice', place: 'a2a:one', seq: 11152, text: "first thing said" }, { id: pots_gw_messages:`a2a:one/2`, at: 1796810688495, channel: 'a2a', from_me: 1, person: 'a2a:@bot', place: 'a2a:one', seq: 11153, text: "the answer, with don't in it" }, { id: pots_gw_messages:`a2a:one/3`, at: 1796810688995, channel: 'a2a', from_me: 0, person: 'a2a:@alice', place: 'a2a:one', seq: 11155, text: "a follow-up" }, { id: pots_gw_messages:`a2a:two/4`, at: 1796810689495, channel: 'a2a', from_me: 0, person: 'a2a:@bob', place: 'a2a:two', seq: 11156, text: "hello from bob" }, { id: pots_gw_messages:`a2a:two/5`, at: 1796810689995, channel: 'a2a', from_me: 0, person: 'a2a:@bob', place: 'a2a:two', seq: 11157, text: "" } ]
-- TABLE DATA: pi_conversations
INSERT [ { id: pi_conversations:00a, owner_conversation_id: 1, owner_task_id: 9, record: '{"id":11,"owner":{"conversationId":1}}', rid: 11 }, { id: pi_conversations:00b, record: '{"id":12,"parent":{"conversationId":11}}', rid: 12 } ]
-- TABLE DATA: about
INSERT RELATION [ { at: d'2026-12-05T12:06:05.771918333Z', id: about:1we7s9tyyt6m373o1x1j, in: journal:wp3c9g3zm2me9vji7e6i, out: task_ref:239 }, { id: about:3f5yadwvs72niisr61188, in: journal:fx4ak4kw3qmfljj4tq6n, out: host:kaguya }, { id: about:c2jqvxzxl8zdlzgu9o1d, in: person:q7, out: service:victoria } ]
-- TABLE DATA: pi_entries
INSERT [ { id: pi_entries:e1, record: "{\"model\":[]}" }, { id: pi_entries:e2, record: "{\"model\":[]}" } ]
"#;

/// A database of its own per test: two tests sharing one would race on the schema and on
/// `REMOVE DATABASE`.
async fn scratch(database: &str) -> Option<(SurrealConfig, tempfile::TempDir)> {
    let Some(config) = address(database) else {
        println!("import: SKIPPED — no SURREALDB_AUTH/SURREAL_AUTH in the environment");
        return None;
    };
    println!("import: {} on {NAMESPACE}/{database}", config.url);
    let db = typed::connect(&config).await.expect("a connection");
    db.query(format!("REMOVE DATABASE IF EXISTS {database};"))
        .await
        .and_then(|response| response.check())
        .expect("removing the scratch database");
    schema::bootstrap(&db, database).await.expect("a database");
    schema::sync(&db).await.expect("applying the schema");

    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("slice.surql");
    std::fs::write(&path, SLICE).expect("the slice on disk");
    Some((config, dir))
}

#[tokio::test]
async fn a_slice_of_the_export_becomes_conversations_and_entries_that_read_back() {
    let Some((config, dir)) = scratch("pots_import_one").await else { return };
    let export: PathBuf = dir.path().join("slice.surql");
    let db = typed::connect(&config).await.expect("a connection");
    let store = typed::TypedStore::new(db);

    let report = import::run(&store, &export, &Options::default())
        .await
        .expect("the import");
    // Two places, two pi_conversations, and the message with no text writes no entry.
    assert_eq!(report.conversations, 2, "{report:?}");
    assert_eq!(report.conversations_written, 2, "{report:?}");
    assert_eq!(report.messages, 5, "{report:?}");
    assert_eq!(report.entries, 4, "{report:?}");
    assert_eq!(report.messages_empty, 1, "{report:?}");
    // Two senders (alice, bob), each written once even though alice wrote two messages; the
    // bot's own turn names a person and must not become one.
    assert_eq!(report.persons, 2, "{report:?}");
    assert_eq!(report.persons_new, 2, "{report:?}");
    assert_eq!(report.entries_with_a_sender, 3, "{report:?}");
    assert_eq!(report.pi_conversations, 2, "{report:?}");
    assert_eq!(report.pi_conversations_written, 2, "{report:?}");
    assert_eq!(report.parented, 1, "{report:?}");
    assert_eq!(report.pi_entries, 2, "{report:?}");
    assert_eq!(report.journal_edges, 3, "{report:?}");
    assert_eq!(report.journal_edges_written, 3, "{report:?}");
    assert_eq!(report.journal_edges_lost, 0, "{report:?}");
    assert_eq!(report.pi_conversations_unreadable, 0, "{report:?}");

    // the kept edges, read back through the only door this runtime has to them: the same reader
    // `pots.rs` gives a person, not a count of rows the import thinks it wrote.
    let kept = tsukuyomi_store::KeptEdges::new(SurrealRunStore::new(config.clone()));
    let edges = kept.journal_edges(10).await.expect("the kept edges");
    assert_eq!(kept.journal_edge_count().await.expect("the edge count"), 3);
    let lines: Vec<String> = edges.iter().map(|edge| format!("{} {}", edge.id, edge.line())).collect();
    assert_eq!(
        lines,
        vec![
            "pots_about:1we7s9tyyt6m373o1x1j journal:wp3c9g3zm2me9vji7e6i -> task_ref:239",
            "pots_about:3f5yadwvs72niisr61188 journal:fx4ak4kw3qmfljj4tq6n -> host:kaguya",
            "pots_about:c2jqvxzxl8zdlzgu9o1d person:q7 -> service:victoria",
        ]
    );
    // The `at` the source wrote survives on the row that had one, and stays absent on the two that did
    // not: 0012 keeps the row as it was, so a missing time must not become a made-up one.
    assert!(edges[0].at.is_some(), "{edges:?}");
    assert_eq!(edges[1].at, None, "{edges:?}");
    assert_eq!(edges[2].at, None, "{edges:?}");
    // The senders: one `person` per address, linked from the entry. Read back from the database
    // rather than trusted from the report.
    let people = store
        .client()
        .query("SELECT address, channel, name, real_name, bot FROM person ORDER BY address;")
        .await
        .expect("the people")
        .take::<Vec<serde_json::Value>>(0)
        .expect("rows");
    assert_eq!(people.len(), 2, "{people:?}");
    assert_eq!(people[0]["address"], "a2a:@alice", "{people:?}");
    assert_eq!(people[1]["address"], "a2a:@bob", "{people:?}");
    assert_eq!(people[0]["channel"], "a2a", "{people:?}");
    // The log says nothing about a display name or whether a sender is a bot; NONE is the
    // honest value, and it must not quietly become a guess.
    assert!(people[0]["name"].is_null() && people[0]["bot"].is_null(), "{people:?}");

    let linked = store
        .client()
        .query(
            "SELECT conversation.key AS conversation, role, sender.address AS sender FROM entry \
             ORDER BY conversation.key, seq;",
        )
        .await
        .expect("the entries")
        .take::<Vec<serde_json::Value>>(0)
        .expect("rows");
    let senders: Vec<(String, String, Option<String>)> = linked
        .iter()
        .map(|row| {
            (
                row["conversation"].as_str().unwrap_or_default().to_string(),
                row["role"].as_str().unwrap_or_default().to_string(),
                row["sender"].as_str().map(str::to_string),
            )
        })
        .collect();
    // Compared as a multiset: `seq` is positional per conversation, and the server's row order for
    // a link-plus-scalar projection is not something this test should depend on.
    let mut got = senders;
    got.sort();
    let mut want = vec![
        ("a2a:one".to_string(), "user".to_string(), Some("a2a:@alice".to_string())),
        ("a2a:one".to_string(), "assistant".to_string(), None),
        ("a2a:one".to_string(), "user".to_string(), Some("a2a:@alice".to_string())),
        ("a2a:two".to_string(), "user".to_string(), Some("a2a:@bob".to_string())),
    ];
    want.sort();
    assert_eq!(got, want, "{linked:?}");

    // The read-back goes through the same reader a sweep uses: a conversation whose history
    // came from the source is history this runtime can see.
    let sweep = Sweep::new(SurrealRunStore::new(config.clone()));
    let said = sweep.since(None, 10).await.expect("the transcript");
    let texts: Vec<&str> = said.iter().map(|line| line.text.as_str()).collect();
    assert_eq!(
        texts,
        vec![
            "first thing said",
            "the answer, with don't in it",
            "a follow-up",
            "hello from bob"
        ]
    );
    assert_eq!(said[0].conversation, "a2a:one");
    assert_eq!(said[1].role, "assistant", "from_me 1 is the bot's own turn");

    // What a resumed turn does, not what a sweep does: the loop's own store loads the imported
    // history and appends one more message to it. `save` refuses anything that is not an append
    // at `entry_count` (`check_prefix`), so this passes only if the entries are numbered 0..n in
    // time order — the global `seq` (11152 here) would be refused as a rewrite.
    let runs = tsukuyomi_store::runs::TypedRunStore::new(
        typed::connect(&config).await.expect("a connection"),
    );
    let stored = runs.load("a2a:one").await.expect("the imported history");
    assert_eq!(stored.messages.len(), 3, "the three messages the log wrote");
    let mut continued = stored.messages.clone();
    continued.push(rig_core::completion::Message::assistant("a third thing"));
    runs.save("a2a:one", tsukuyomi_core::TurnState::finished(&continued))
        .await
        .expect("appending a turn to an imported conversation");
    let reloaded = runs.load("a2a:one").await.expect("the continued history");
    assert_eq!(reloaded.messages.len(), 4, "the appended turn is in the transcript");

    // The parent the second row names is a link now, not a number in a report.
    let child = store
        .client()
        .query("SELECT parent FROM conversation WHERE key = 'pots:12';")
        .await
        .expect("the child")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a row");
    assert!(child[0]["parent"].is_string(), "{child:?}");

    // A second run finds the mark and writes nothing.
    let before = store
        .client()
        .query("SELECT count() FROM entry GROUP ALL;")
        .await
        .expect("counting entries")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a count");
    let again = import::run(&store, &export, &Options::default())
        .await
        .expect("the second import");
    assert_eq!(again.entries, 0, "{again:?}");
    assert_eq!(again.conversations_written, 0, "{again:?}");
    assert_eq!(again.resumed_past, 4, "{again:?}");
    // Idempotent on the source's ids: the second run writes the same three edges again and there are
    // still three, not six.
    assert_eq!(again.journal_edges_written, 3, "{again:?}");
    assert_eq!(kept.journal_edge_count().await.expect("the edge count"), 3);
    // And the senders are looked up, not appended: no new `person` row, one per address.
    assert_eq!(again.persons_new, 0, "{again:?}");
    let still_people = store
        .client()
        .query("SELECT count() AS people FROM person GROUP ALL;")
        .await
        .expect("the people")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a count");
    assert_eq!(still_people[0]["people"], 2, "{still_people:?}");


    let count = store
        .client()
        .query("SELECT count() FROM entry GROUP ALL;")
        .await
        .expect("counting entries")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a count");
    // Five: the four the log wrote, plus the turn the save appended over them. The second import
    // adds none of its own.
    assert_eq!(count[0]["count"], before[0]["count"], "the second run added nothing");
    assert_eq!(count[0]["count"], 5, "four imported and one appended");

    // The run above resumed past the mark, so it never looked a person up — the branch that finds
    // an existing `person` went unexercised. Dropping the mark forces a rewrite of every
    // conversation, which resolves every sender again: each must be *found*, not created.
    store
        .client()
        .query("DELETE sweep:import;")
        .await
        .expect("dropping the mark");
    let reimport = import::run(&store, &export, &Options::default())
        .await
        .expect("the reimport");
    assert_eq!(reimport.resumed_past, 0, "{reimport:?}");
    assert_eq!(reimport.entries, 4, "every conversation was rewritten");
    assert_eq!(reimport.entries_with_a_sender, 3, "{reimport:?}");
    assert_eq!(reimport.persons, 2, "two addresses, both found");
    assert_eq!(reimport.persons_new, 0, "{reimport:?}");
    assert_eq!(reimport.journal_edges_written, 3, "{reimport:?}");
    let after = store
        .client()
        .query("SELECT count() AS people FROM person GROUP ALL;")
        .await
        .expect("the people")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a count");
    assert_eq!(after[0]["people"], 2, "{after:?}");
    let unlinked = store
        .client()
        .query("SELECT count() AS n FROM entry WHERE role = 'user' AND sender = NONE GROUP ALL;")
        .await
        .expect("counting unlinked entries")
        .take::<Vec<serde_json::Value>>(0)
        .expect("a count");
    assert_eq!(unlinked[0]["n"], 0, "a rewritten entry keeps its sender");
}

#[tokio::test]
async fn a_limited_run_stops_on_a_mark_and_the_next_one_continues() {
    let Some((config, dir)) = scratch("pots_import_two").await else { return };
    let export: PathBuf = dir.path().join("slice.surql");
    let db = typed::connect(&config).await.expect("a connection");
    let store = typed::TypedStore::new(db);

    let first = import::run(
        &store,
        &export,
        &Options { limit: Some(1), dry_run: false },
    )
    .await
    .expect("the first run");
    assert_eq!(first.conversations_written + first.pi_conversations_written, 1, "{first:?}");
    assert_eq!(first.mark.as_deref(), Some("a2a:one"));

    let second = import::run(&store, &export, &Options::default())
        .await
        .expect("the second run");
    assert_eq!(second.resumed_past, 1, "{second:?}");
    assert_eq!(second.conversations_written, 1, "{second:?}");
    assert_eq!(second.pi_conversations_written, 2, "{second:?}");
}

/// A rerun over a changed export must not keep a time the source no longer has: the upsert is on
/// The source's key and `at` is set *and cleared*, so an edge that loses its `at` loses it here too.
#[tokio::test]
async fn an_edge_that_loses_its_time_loses_it_on_reimport() {
    let Some((config, _dir)) = scratch("pots_import_changed").await else { return };
    let db = typed::connect(&config).await.expect("a connection");
    let store = typed::TypedStore::new(db);
    let dir = tempfile::tempdir().expect("a temporary directory");

    // The export as it first was: one edge, with the source's time on it.
    let first = dir.path().join("first.surql");
    std::fs::write(
        &first,
        "-- TABLE DATA: about\nINSERT RELATION [ { at: d'2026-12-05T12:06:05.771918333Z', \
         id: about:staleTime0000000000000, in: journal:wp3c, out: host:kaguya } ]\n",
    )
    .expect("the first export");
    let written = import::run(&store, &first, &Options::default())
        .await
        .expect("the first import");
    assert_eq!(written.journal_edges_written, 1, "{written:?}");

    let kept = tsukuyomi_store::KeptEdges::new(SurrealRunStore::new(config.clone()));
    let edges = kept.journal_edges(10).await.expect("the kept edge");
    assert_eq!(edges.len(), 1, "{edges:?}");
    assert!(
        edges[0].at.is_some(),
        "the first import keeps pots' time: {edges:?}"
    );

    // The same edge, in an export where the source dropped the time.
    let second = dir.path().join("second.surql");
    std::fs::write(
        &second,
        "-- TABLE DATA: about\nINSERT RELATION [ { id: about:staleTime0000000000000, \
         in: journal:wp3c, out: host:kaguya } ]\n",
    )
    .expect("the second export");
    let rewritten = import::run(&store, &second, &Options::default())
        .await
        .expect("the reimport");
    assert_eq!(rewritten.journal_edges_written, 1, "{rewritten:?}");

    let edges = kept.journal_edges(10).await.expect("the rewritten edge");
    assert_eq!(edges.len(), 1, "still one edge: {edges:?}");
    assert_eq!(
        edges[0].at, None,
        "the time the source no longer has is gone, not kept: {edges:?}"
    );
    assert_eq!(
        kept.journal_edge_count().await.expect("the edge count"),
        1,
        "the rerun rewrote the row rather than adding one"
    );
}
