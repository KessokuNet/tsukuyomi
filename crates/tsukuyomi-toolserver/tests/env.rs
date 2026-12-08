//! pots' environment surface, called the way `RemoteExecutionEnv` calls it.
//!
//! The arguments and the answers here are the ones `src/core/remote-env.ts` sends and reads:
//! a working directory relative to the one the connection named, `FileInfo` with its
//! `mtimeMs`, lines as `{text, terminated}`, bytes as base64, a command's output as chunks
//! and its answer as `{exitCode}`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tsukuyomi_toolserver::env::Env;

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
        PathBuf::from("/var/tmp").join(format!("tsukuyomi-env-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    Scratch(directory)
}

/// An environment whose frames nobody reads: the calls in these tests answer in one frame.
fn env(cwd: &Path) -> (Env, mpsc::UnboundedReceiver<tsukuyomi_toolhost::Frame>) {
    let (frames, receiver) = mpsc::unbounded_channel();
    (
        Env::new(cwd.to_path_buf(), BTreeMap::new(), frames),
        receiver,
    )
}

async fn call(env: &Env, id: u64, method: &str, args: Value) -> Result<Value, String> {
    env.call(id, method, &args, None)
        .await
        .map_err(|error| format!("{} {}: {}", error.kind.as_str(), error.code, error.message))
}

#[tokio::test]
async fn a_command_runs_in_the_connection_directory_and_answers_its_exit_code() {
    let directory = scratch("exec");
    let (env, _frames) = env(&directory);
    std::fs::write(directory.join("here.txt"), "present").expect("a file");

    let answer = call(&env, 1, "exec", json!({"command": "ls here.txt; exit 3"}))
        .await
        .expect("a command");
    assert_eq!(answer["exitCode"], 3);
    assert!(answer.get("spillPath").is_none());

    // An argv array runs its program directly, without a shell to parse it.
    let answer = call(&env, 2, "exec", json!({"command": ["printf", "%s", "a b"]}))
        .await
        .expect("a command");
    assert_eq!(answer["exitCode"], 0);

    // A directory that does not exist is the spawn failure pots names.
    let error = call(
        &env,
        3,
        "exec",
        json!({"command": "true", "options": {"cwd": "nowhere"}}),
    )
    .await
    .expect_err("no such directory");
    assert!(error.contains("spawn_error"), "{error}");
    assert!(error.contains("Cannot execute bash commands"), "{error}");
}

#[tokio::test]
async fn a_command_that_times_out_says_so() {
    let directory = scratch("timeout");
    let (env, _frames) = env(&directory);
    let error = call(
        &env,
        1,
        "exec",
        json!({"command": "sleep 30", "options": {"timeout": 150}}),
    )
    .await
    .expect_err("a timeout");
    assert!(error.contains("timeout"), "{error}");
}

#[tokio::test]
async fn output_past_the_spill_thresholds_lands_in_a_file() {
    let directory = scratch("spill");
    let (env, _frames) = env(&directory);
    let answer = call(
        &env,
        1,
        "exec",
        json!({
            "command": "seq 1 5000",
            "options": {"spill": {"afterBytes": 100, "afterLines": 10}},
        }),
    )
    .await
    .expect("a command");
    assert_eq!(answer["exitCode"], 0);
    let spill = answer["spillPath"].as_str().expect("a spill file");
    let text = std::fs::read_to_string(spill).expect("the spill file");
    assert!(
        text.starts_with("1\n2\n"),
        "the whole output, from the start"
    );
    assert!(text.trim_end().ends_with("5000"));
    let _ = std::fs::remove_file(spill);
}

#[tokio::test]
async fn files_read_write_and_describe_themselves_the_way_pots_expects() {
    let directory = scratch("files");
    let (env, _frames) = env(&directory);

    call(&env, 1, "createDir", json!({"path": "sub/dir"}))
        .await
        .expect("a directory");
    call(
        &env,
        2,
        "writeFile",
        json!({"path": "sub/dir/a.txt", "content": {"text": "one\ntwo\nthree\n"}}),
    )
    .await
    .expect("a write");

    let text = call(&env, 3, "readTextFile", json!({"path": "sub/dir/a.txt"}))
        .await
        .expect("a read");
    assert_eq!(text, json!("one\ntwo\nthree\n"));

    let lines = call(
        &env,
        4,
        "readTextLines",
        json!({"path": "sub/dir/a.txt", "options": {"maxLines": 2}}),
    )
    .await
    .expect("lines");
    assert_eq!(lines, json!(["one", "two"]));

    let info = call(&env, 5, "fileInfo", json!({"path": "sub/dir/a.txt"}))
        .await
        .expect("info");
    assert_eq!(info["name"], "a.txt");
    assert_eq!(info["kind"], "file");
    assert_eq!(info["size"], 14);
    assert!(info["mtimeMs"].as_f64().expect("a number") > 0.0);
    assert_eq!(
        info["path"],
        directory.join("sub/dir/a.txt").display().to_string()
    );

    let listed = call(&env, 6, "listDir", json!({"path": "sub/dir"}))
        .await
        .expect("a listing");
    let names: Vec<&str> = listed
        .as_array()
        .expect("a list")
        .iter()
        .map(|entry| entry["name"].as_str().expect("a name"))
        .collect();
    assert_eq!(names, ["a.txt"]);

    assert_eq!(
        call(&env, 7, "exists", json!({"path": "sub/dir/a.txt"}))
            .await
            .expect("exists"),
        json!(true)
    );
    assert_eq!(
        call(&env, 8, "exists", json!({"path": "sub/dir/nope"}))
            .await
            .expect("exists"),
        json!(false)
    );

    // Bytes go over the wire as base64 and come back the same.
    call(
        &env,
        9,
        "writeFile",
        json!({"path": "bytes.bin", "content": {"bytes": "AAECAP8="}}),
    )
    .await
    .expect("a write");
    assert_eq!(
        call(&env, 10, "readBinaryFile", json!({"path": "bytes.bin"}))
            .await
            .expect("a read"),
        json!("AAECAP8=")
    );

    let error = call(&env, 11, "readTextFile", json!({"path": "missing.txt"}))
        .await
        .expect_err("a missing file");
    assert!(error.starts_with("file not_found"), "{error}");
}

#[tokio::test]
async fn a_text_line_reader_hands_over_lines_and_says_which_ended() {
    let directory = scratch("lines");
    let (env, _frames) = env(&directory);
    std::fs::write(directory.join("lines.txt"), "first\nsecond\nlast").expect("a file");

    let opened = call(&env, 1, "openTextLineReader", json!({"path": "lines.txt"}))
        .await
        .expect("a reader");
    let handle = opened["handle"].as_str().expect("a handle").to_string();

    for (id, expected) in [
        (2u64, json!({"text": "first", "terminated": true})),
        (3, json!({"text": "second", "terminated": true})),
        (4, json!({"text": "last", "terminated": false})),
    ] {
        assert_eq!(
            call(&env, id, "readHandleLine", json!({"handle": handle}))
                .await
                .expect("a line"),
            expected
        );
    }
    assert_eq!(
        call(&env, 5, "readHandleLine", json!({"handle": handle}))
            .await
            .expect("the end"),
        Value::Null
    );
    call(&env, 6, "closeHandle", json!({"handle": handle}))
        .await
        .expect("a close");
    let error = call(&env, 7, "readHandleLine", json!({"handle": handle}))
        .await
        .expect_err("a closed reader");
    assert!(error.contains("no handle"), "{error}");
}

#[tokio::test]
async fn a_binary_reader_reads_ranges_and_locates_lines() {
    let directory = scratch("binary");
    let (env, _frames) = env(&directory);
    std::fs::write(directory.join("mixed.txt"), "one\ntwo\nthree\n").expect("a file");

    let opened = call(&env, 1, "openBinaryReader", json!({"path": "mixed.txt"}))
        .await
        .expect("a reader");
    let handle = opened["handle"].as_str().expect("a handle").to_string();

    let info = call(&env, 2, "readHandleInfo", json!({"handle": handle}))
        .await
        .expect("info");
    assert_eq!(info["kind"], "file");
    assert_eq!(info["size"], 14);

    assert_eq!(
        call(
            &env,
            3,
            "readHandleBytes",
            json!({"handle": handle, "offset": 4, "length": 3})
        )
        .await
        .expect("bytes"),
        json!("dHdv") // "two"
    );

    let scan = call(
        &env,
        4,
        "readHandleScan",
        json!({"handle": handle, "options": {"startLine": 1, "endLine": 3}}),
    )
    .await
    .expect("a scan");
    assert_eq!(scan["newlines"], 3);
    assert_eq!(scan["start"], 4);
    assert_eq!(scan["end"], 13);
    assert_eq!(scan["firstLineEnd"], 7);
    assert_eq!(scan["lastLineStart"], 8);
    assert_eq!(scan["selectedBytes"], 9);
    assert_eq!(scan["firstLineBytes"], 3);

    call(&env, 5, "closeHandle", json!({"handle": handle}))
        .await
        .expect("a close");
}

#[tokio::test]
async fn a_directory_reader_pages_and_a_watcher_reports_a_change() {
    let directory = scratch("watch");
    let (env, mut frames) = env(&directory);
    std::fs::create_dir_all(directory.join("watched")).expect("a directory");

    let opened = call(&env, 1, "openDirReader", json!({"path": "watched"}))
        .await
        .expect("a reader");
    let handle = opened["handle"].as_str().expect("a handle").to_string();
    let page = call(
        &env,
        2,
        "readHandleDir",
        json!({"handle": handle, "maxEntries": 10}),
    )
    .await
    .expect("a page");
    assert_eq!(page["entries"], json!([]));
    assert_eq!(page["done"], true);
    call(&env, 3, "closeHandle", json!({"handle": handle}))
        .await
        .expect("a close");

    let opened = call(
        &env,
        4,
        "watch",
        json!({"targets": [{"path": "watched", "recursive": true}]}),
    )
    .await
    .expect("a watcher");
    assert_eq!(opened["mode"], "polling");

    std::fs::write(directory.join("watched/new.txt"), "written").expect("a write");
    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), frames.recv())
        .await
        .expect("a change")
        .expect("a frame");
    let change = frame.change().expect("a change frame");
    assert_eq!(change["kind"], "paths");
    let paths = change["paths"].as_array().expect("paths");
    assert!(
        paths
            .iter()
            .any(|path| path.as_str().unwrap_or_default().ends_with("new.txt")),
        "{paths:?}"
    );
}

/// A change frame's payload, as the wire carries it.
trait Change {
    fn change(&self) -> Option<&Value>;
}

impl Change for tsukuyomi_toolhost::Frame {
    fn change(&self) -> Option<&Value> {
        match self {
            tsukuyomi_toolhost::Frame::Event { change, .. } => change.as_ref(),
            _ => None,
        }
    }
}
