//! Artifacts on a SurrealDB bucket, against an in-memory engine: the schema as
//! shipped (`schema::sync`), the store's put/get/list/delete over it.
//!
//! One test, because the behaviours it pins are one rule with four faces: an
//! artifact is its content (the same bytes are one artifact, first writer stays),
//! its bytes are written before its record and hash to its id when read back, its
//! listing is rows only, and deleting it removes record and bytes together. The
//! database is embedded (`connect("memory")`), discarded when the test ends.

use tsukuyomi::schema;
use tsukuyomi_store::model::ArtifactVisibility;
use tsukuyomi_store::{Artifacts, Put};

/// A record id as the store's string ids spell it (`artifact:<key>`):
/// surrealdb-types' `RecordId` has no `Display`, and its key here is the
/// digest prefix the writer minted.
fn artifact_id(id: &surrealdb::types::RecordId) -> String {
    match &id.key {
        surrealdb::types::RecordIdKey::String(key) => format!("{}:{key}", id.table),
        other => format!("{}:{other:?}", id.table),
    }
}

// The embedded engine's schema sync recurses deeper than a test thread's
// default stack; run the body on a thread with room for it.
#[test]
fn bytes_go_first_and_the_same_bytes_are_one_artifact() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(bytes_go_first_and_the_same_bytes_are_one_artifact_async());
        })
        .expect("spawn the test thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn bytes_go_first_and_the_same_bytes_are_one_artifact_async() {
    let db = surrealdb::engine::any::connect("memory")
        .await
        .expect("an in-memory database");
    db.use_ns("tsukuyomi").use_db("kaguya")
        .await
        .expect("selecting the test database");
    schema::bootstrap(&db, "kaguya")
        .await
        .expect("a database");
    // The schema's bucket builds on a server's global bucket (0029), which an
    // embedded engine is not: sync with the memory backend substituted, so
    // the store below runs over bytes that need no server.
    schema::sync_memory_bucket(&db).await.expect("applying the schema");
    let artifacts = Artifacts::new(db.clone());

    // sha256("x"), minted by hand here so the id below is checked, not echoed.
    let kept = artifacts
        .put(Put {
            bytes: b"x",
            name: Some("notes.txt"),
            content_type: None,
            about: Some("standup notes"),
            source: Some("discord:#general/m1"),
            by: Some("discord:@you"),
            visibility: ArtifactVisibility::Unlisted,
        })
        .await
        .expect("kept");
    assert!(kept.created, "the first put creates");
    assert_eq!(
        artifact_id(&kept.artifact.id.clone().expect("an id")),
        "artifact:2d711642b726b044"
    );
    assert_eq!(kept.artifact.size, 1);
    assert_eq!(
        kept.artifact.visibility,
        ArtifactVisibility::Unlisted,
        "unlisted unless a put says listed"
    );
    assert_eq!(
        kept.artifact.content_type.as_deref(),
        Some("text/plain"),
        "inferred from the name when the put does not say"
    );
    assert_eq!(
        kept.artifact.text.as_deref(),
        Some("x"),
        "a text artifact's text is what fulltext and the embedding sweep read"
    );

    // The same bytes again: one artifact, and the first writer's record stands.
    let again = artifacts
        .put(Put {
            bytes: b"x",
            name: Some("other.txt"),
            about: Some("changed"),
            ..Default::default()
        })
        .await
        .expect("kept again");
    assert!(!again.created, "the second put creates nothing");
    assert_eq!(again.artifact.id, kept.artifact.id);
    assert_eq!(again.artifact.name.as_deref(), Some("notes.txt"));
    assert_eq!(again.artifact.about.as_deref(), Some("standup notes"));

    let got = artifacts
        .get("2d711642b726b044")
        .await
        .expect("readable")
        .expect("there");
    assert_eq!(got.bytes, b"x");
    assert!(
        artifacts
            .get("0000000000000000")
            .await
            .expect("readable")
            .is_none(),
        "a well-formed id with no artifact behind it"
    );
    assert!(
        artifacts.get("nope").await.is_err(),
        "an id that is not one is refused, not read as missing"
    );

    // The record is the index: filtered by `about`, no bytes fetched.
    let listed = artifacts
        .list(Some("STANDUP"), None, 20)
        .await
        .expect("listed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, kept.artifact.id);
    assert!(
        artifacts
            .list(Some("absent"), None, 20)
            .await
            .expect("listed")
            .is_empty()
    );

    // Opaque bytes: kept and read back byte for byte, with no text on the row.
    let blob = artifacts
        .put(Put {
            bytes: &[0, 159, 255, 10],
            name: Some("blob.bin"),
            visibility: ArtifactVisibility::Listed,
            ..Default::default()
        })
        .await
        .expect("kept");
    assert!(blob.created);
    assert_eq!(blob.artifact.text, None);
    assert_eq!(
        blob.artifact.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let blob_id = artifact_id(&blob.artifact.id.clone().expect("an id"));
    let blob_got = artifacts
        .get(&blob_id)
        .await
        .expect("readable")
        .expect("there");
    assert_eq!(blob_got.bytes, [0, 159, 255, 10]);
    assert_eq!(blob.artifact.visibility, ArtifactVisibility::Listed);

    // Listed is viewer-side only: the bot's list sees every artifact, the
    // viewer's filtered list only the listed one, and `record` reads a row
    // without its bytes (here: a row whose bytes are about to be tampered).
    assert_eq!(
        artifacts.list(None, None, 20).await.expect("listed").len(),
        2,
        "the unfiltered list sees listed and unlisted alike"
    );
    let viewer = artifacts
        .list_listed(None, 20)
        .await
        .expect("the viewer list");
    assert_eq!(
        viewer.len(),
        1,
        "only the listed artifact is in the viewer list"
    );
    assert_eq!(viewer[0].id, blob.artifact.id);
    let row = artifacts
        .record("2d711642b726b044")
        .await
        .expect("readable")
        .expect("there");
    assert_eq!(row.id, kept.artifact.id);
    assert_eq!(row.visibility, ArtifactVisibility::Unlisted);

    // Bytes that no longer hash to the record's digest are refused, not served
    // under its id.
    db.query(
        "file::put(type::file('artifacts', '/2d/2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881'), 'tampered');",
    )
    .await
    .and_then(|response| response.check())
    .expect("tampering");
    assert!(
        artifacts.get("2d711642b726b044").await.is_err(),
        "the id is a function of the bytes; other bytes under it are corruption"
    );

    // Delete removes the record and the bytes; twice is "was not there".
    let removed = artifacts
        .delete("2d711642b726b044")
        .await
        .expect("removed")
        .expect("it was there");
    assert_eq!(
        removed.sha256,
        "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881"
    );
    assert!(
        artifacts
            .get("2d711642b726b044")
            .await
            .expect("readable")
            .is_none()
    );
    assert!(
        artifacts
            .delete("2d711642b726b044")
            .await
            .expect("removed again")
            .is_none()
    );
}
