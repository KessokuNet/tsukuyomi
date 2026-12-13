//! Runtime-created forms on an in-memory engine: the store's
//! put/get/list/delete over 0030 alone.
//!
//! One test, because the behaviours it pins are one rule with four faces:
//! a form is one row per name (a re-put edits it — new modal, new `by` —
//! and the first put's `created_at` stays), `get` reads that row back, and
//! `delete` removes it so a folder file of the same name would apply again
//! (the platform's fallback, not the store's).
//!
//! Only `0030_forms.surql` is applied, not the shipped schema whole: the
//! form table depends on no bucket, so this test needs none of the
//! embedded-engine global-bucket setup the artifacts suite carries for
//! 0029. The database is embedded (`connect("memory")`), discarded when
//! the test ends.

use tsukuyomi_store::Forms;

const SCHEMA_0030: &str = include_str!("../../../database/schema/0030_forms.surql");

// The embedded engine's schema work recurses deeper than a test thread's
// default stack (as in `tests/artifacts.rs`); run the body on a thread
// with room for it.
#[test]
fn a_reput_edits_the_one_row_and_delete_hands_the_name_back() {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(forms_async());
        })
        .expect("spawn the test thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn forms_async() {
    let db = surrealdb::engine::any::connect("memory")
        .await
        .expect("an in-memory database");
    db.use_ns("tsukuyomi")
        .use_db("kaguya")
        .await
        .expect("selecting the test database");
    db.query(SCHEMA_0030)
        .await
        .and_then(|response| response.check())
        .expect("applying 0030");
    let forms = Forms::new(db);

    let first_modal = r#"{"title": "Report a bug", "components": []}"#;
    let kept = forms
        .put("bug", first_modal, Some("bot"))
        .await
        .expect("kept");
    assert_eq!(kept.name, "bug");
    assert_eq!(kept.modal, first_modal);
    assert_eq!(kept.by.as_deref(), Some("bot"));

    let got = forms
        .get("bug")
        .await
        .expect("readable")
        .expect("there");
    assert_eq!(got.modal, first_modal);
    assert!(forms.get("absent").await.expect("readable").is_none());
    assert!(
        forms.get("../secrets").await.is_err(),
        "a name no button could name is refused, not read as missing"
    );

    // A re-put edits the one row: new modal, new provenance, first
    // created_at kept.
    let edited_modal = r#"{"title": "Report a bug (edited)", "components": []}"#;
    let edited = forms
        .put("bug", edited_modal, Some("discord:@7"))
        .await
        .expect("kept again");
    assert_eq!(edited.modal, edited_modal);
    assert_eq!(edited.by.as_deref(), Some("discord:@7"));
    assert_eq!(
        edited.created_at, kept.created_at,
        "the first put's time stays across an edit"
    );

    forms
        .put("survey", r#"{"title": "Survey", "components": []}"#, None)
        .await
        .expect("kept");
    let names: Vec<String> = forms
        .list()
        .await
        .expect("listed")
        .into_iter()
        .map(|form| form.name)
        .collect();
    assert_eq!(names, ["bug", "survey"], "one row per name, by name");

    // Delete hands the name back (to any folder file); twice is "was not
    // there".
    let removed = forms
        .delete("bug")
        .await
        .expect("removed")
        .expect("it was there");
    assert_eq!(removed.name, "bug");
    assert!(forms.get("bug").await.expect("readable").is_none());
    assert!(forms.delete("bug").await.expect("removed again").is_none());
    let names: Vec<String> = forms
        .list()
        .await
        .expect("listed")
        .into_iter()
        .map(|form| form.name)
        .collect();
    assert_eq!(names, ["survey"]);
}
