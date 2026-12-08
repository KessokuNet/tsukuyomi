//! The built-ins, called the way a client calls them, with the shapes pots gives them.
//!
//! No socket here: this is the tool table itself, so a failure names the tool rather than
//! the wire.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use tsukuyomi_toolserver::{Registry, Session};

/// A scratch directory under `/var/tmp` that removes itself when the test ends.
struct Scratch(PathBuf);

impl std::ops::Deref for Scratch {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(name: &str) -> Scratch {
    let directory =
        PathBuf::from("/var/tmp").join(format!("tsukuyomi-tools-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    Scratch(directory)
}

async fn call(session: &Session, tool: &str, arguments: Value) -> Result<Value, String> {
    Registry::builtin()
        .call(tool, &arguments, session, None)
        .await
        .map_err(|error| error.message)
}

#[tokio::test]
async fn write_then_read_round_trips_through_the_filesystem() {
    let directory = scratch("write");
    let session = Session::new(&*directory);

    let wrote = call(
        &session,
        "write",
        json!({"path": "made/up/dir/file.txt", "content": "alpha\nbeta\n"}),
    )
    .await
    .expect("a write");
    assert_eq!(
        wrote,
        json!("Successfully wrote to made/up/dir/file.txt"),
        "pots' own answer"
    );
    assert!(
        directory.join("made/up/dir/file.txt").exists(),
        "parents and all"
    );

    let read = call(&session, "read", json!({"path": "made/up/dir/file.txt"}))
        .await
        .expect("a read");
    assert_eq!(read, json!("alpha\nbeta"));
}

#[tokio::test]
async fn edit_replaces_once_and_refuses_an_ambiguous_match() {
    let directory = scratch("edit");
    let session = Session::new(&*directory);
    let file = directory.join("code.rs");
    std::fs::write(&file, "fn main() {\n    let x = 1;\n}\n").expect("a file");

    let edited = call(
        &session,
        "edit",
        json!({
            "path": "code.rs",
            "edits": [{"oldText": "let x = 1;", "newText": "let x = 2;"}],
        }),
    )
    .await
    .expect("an edit");
    assert_eq!(
        edited["output"],
        "Successfully replaced 1 block(s) in code.rs."
    );
    assert_eq!(edited["replacements"], 1);
    assert_eq!(
        std::fs::read_to_string(&file).expect("the file"),
        "fn main() {\n    let x = 2;\n}\n"
    );

    // The unique-match rule, in pots' words.
    std::fs::write(&file, "same\nsame\n").expect("a file");
    let error = call(
        &session,
        "edit",
        json!({"path": "code.rs", "edits": [{"oldText": "same", "newText": "other"}]}),
    )
    .await
    .expect_err("an ambiguous edit is refused");
    assert_eq!(
        error,
        "Found 2 occurrences of the text in code.rs. The text must be unique. Please provide more context to make it unique.",
        "pots' wording for a single edit"
    );

    let error = call(
        &session,
        "edit",
        json!({"path": "code.rs", "edits": [{"oldText": "not there", "newText": "x"}]}),
    )
    .await
    .expect_err("a missing edit is refused");
    assert!(
        error.starts_with("Could not find the exact text in code.rs."),
        "pots' wording for a single edit: {error}"
    );

    let error = call(
        &session,
        "edit",
        json!({"path": "code.rs", "edits": [{"oldText": "same\nsame", "newText": "same\nsame"}]}),
    )
    .await
    .expect_err("an edit that changes nothing is refused");
    assert!(error.starts_with("No changes made to code.rs."));
}

#[tokio::test]
async fn grep_prints_paths_and_line_numbers() {
    let directory = scratch("grep");
    let session = Session::new(&*directory);
    std::fs::write(directory.join("one.txt"), "hello\nworld\nhello again\n").expect("a file");
    std::fs::write(directory.join("two.txt"), "nothing here\n").expect("a file");

    let found = call(&session, "grep", json!({"pattern": "hello", "path": "."}))
        .await
        .expect("a search");
    let found = found.as_str().expect("text");
    let mut lines: Vec<&str> = found.lines().collect();
    lines.sort_unstable();
    assert_eq!(lines, ["one.txt:1: hello", "one.txt:3: hello again"]);

    let none = call(&session, "grep", json!({"pattern": "zzz", "path": "."}))
        .await
        .expect("a search");
    assert_eq!(none, json!("No matches found"));
}

#[tokio::test]
async fn find_walks_a_tree_and_respects_the_search_root() {
    let directory = scratch("find");
    let session = Session::new(&*directory);
    std::fs::create_dir_all(directory.join("src/nested")).expect("a tree");
    std::fs::write(directory.join("src/a.rs"), "").expect("a file");
    std::fs::write(directory.join("src/nested/b.rs"), "").expect("a file");
    std::fs::write(directory.join("src/c.txt"), "").expect("a file");

    let found = call(&session, "find", json!({"pattern": "*.rs", "path": "src"}))
        .await
        .expect("a walk");
    let mut paths: Vec<String> = found
        .as_str()
        .expect("text")
        .lines()
        .map(str::to_string)
        .collect();
    paths.sort();
    assert_eq!(paths, ["a.rs", "nested/b.rs"]);
}

#[tokio::test]
async fn bash_answers_pots_shape_and_notes_a_nonzero_exit() {
    let directory = scratch("bash");
    let session = Session::new(&*directory);

    let ok = call(
        &session,
        "bash",
        json!({"command": "echo out; echo err >&2"}),
    )
    .await
    .expect("a command");
    assert_eq!(ok["exitCode"], 0);
    assert_eq!(ok["truncated"], false);
    assert_eq!(ok["output"], "out\nerr\n");

    let failed = call(&session, "bash", json!({"command": "exit 3"}))
        .await
        .expect("a command");
    assert_eq!(failed["exitCode"], 3);
    assert!(
        failed["output"]
            .as_str()
            .expect("text")
            .contains("[Command exited with code 3]")
    );

    let timeout = call(
        &session,
        "bash",
        json!({"command": "sleep 5", "timeout": 0.2}),
    )
    .await
    .expect_err("a timeout");
    assert_eq!(timeout, "Command timed out after 0.2 seconds");
}

#[tokio::test]
async fn an_unknown_tool_is_a_protocol_failure() {
    let directory = scratch("unknown");
    let session = Session::new(&*directory);
    let error = call(&session, "nope", json!({}))
        .await
        .expect_err("no such tool");
    assert_eq!(error, "no such tool: nope");
}
