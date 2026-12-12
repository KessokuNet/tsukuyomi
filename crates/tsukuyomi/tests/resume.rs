//! The claim this repository makes, tested the only way it can be: two processes.
//!
//! A turn is driven to the moment after its first tool batch is checkpointed, and the
//! process exits — as if killed. A second process starts, sees the checkpoint, and finishes
//! the turn. What must hold afterwards:
//!
//! 1. the tool ran **once** (the log has one line), not once per process;
//! 2. the second process did **not** re-run the first process's work: one tool batch there,
//!    none here;
//! 3. the run answered, and the answer came from a model call *after* the tool result;
//! 4. the run in flight is gone, and the conversation has both sides of the turn.
//!
//! The two halves are the binary's own hidden subcommands, run as child processes, so
//! nothing about the boundary is shared memory.

use std::path::{Path, PathBuf};
use std::process::Command;

/// A directory of this test's own, under `target/`.
fn a_directory(name: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("resume-{name}"));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("a temporary directory");
    root
}

/// Run one half in a process of its own and return its stdout.
fn a_half(command: &str, directory: &Path) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_tsukuyomi"))
        .arg(command)
        .arg("--dir")
        .arg(directory)
        .output()
        .expect("the binary runs");
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    assert!(
        output.status.success(),
        "`{command}` failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    stdout
}

/// How many lines a file has, or zero when it is not there.
fn lines(path: &Path) -> usize {
    std::fs::read_to_string(path)
        .map(|text| text.lines().count())
        .unwrap_or(0)
}

#[test]
fn a_turn_killed_after_its_tools_finishes_with_the_tools_run_once() {
    let directory = a_directory("once");

    // Process 1: start the turn, let it call the tool, checkpoint, die.
    let first = a_half("__offline-half", &directory);
    assert!(
        first.contains("started status=Suspended model_calls=1 tool_batches=1"),
        "the first process started the run, called the model once and ran one tool batch:\n{first}"
    );
    assert!(
        first.contains("left in flight, checkpointed"),
        "and left it in flight rather than answering:\n{first}"
    );
    let log = directory.join("tools.log");
    assert_eq!(lines(&log), 1, "the tool ran once in the first process");
    let stored = std::fs::read_to_string(directory.join("store").join("offline.json"))
        .expect("the store has the conversation");
    assert!(
        stored.contains("\"run\""),
        "the checkpoint is on disk:\n{stored}"
    );
    assert!(
        stored.contains("\"messages\": []"),
        "and the conversation is empty until the turn ends:\n{stored}"
    );

    // Process 2: a new process, the same directory. It must find the run, not start one.
    let second = a_half("__offline-finish", &directory);
    assert!(
        second.contains("resumed status=Done model_calls=1 tool_batches=0"),
        "the second process resumed, called the model once and ran no tool batch:\n{second}"
    );
    assert!(
        second.contains("tool result present: true"),
        "the model was asked *after* the tool result, with the tool call and its answer in \
         the history:\n{second}"
    );
    assert!(
        second.contains(&format!("offline: answer: {}", tsukuyomi::offline::ANSWER)),
        "the run answered:\n{second}"
    );

    // The property the whole design is for.
    assert_eq!(
        lines(&log),
        1,
        "the tool ran exactly once, across both processes"
    );
    let stored = std::fs::read_to_string(directory.join("store").join("offline.json"))
        .expect("the store has the conversation");
    assert!(
        !stored.contains("\"run\""),
        "the finished run is cleared from the store:\n{stored}"
    );
    assert!(
        stored.contains(tsukuyomi::offline::ANSWER),
        "the turn is kept as conversation history:\n{stored}"
    );
}

#[test]
fn a_turn_killed_mid_batch_runs_each_tool_once() {
    let directory = a_directory("mid-batch");
    let log = directory.join("tools.log");

    // Process 1: the model calls `note` twice in one batch; the process dies
    // after the first call is answered and checkpointed, before the second runs.
    let first = a_half("__offline-mid", &directory);
    assert!(
        first.contains("started status=Suspended model_calls=1 tool_batches=1"),
        "the first process started the run and stopped mid-batch:\n{first}"
    );
    assert_eq!(lines(&log), 1, "only the first call ran");
    let stored = std::fs::read_to_string(directory.join("store").join("offline.json"))
        .expect("the store has the conversation");
    assert!(stored.contains("\"run\""), "a mid-batch checkpoint is on disk");

    // Process 2: resumes mid-batch. The first call must not run again; the
    // second runs once; then the model is asked with both results behind it.
    let second = a_half("__offline-finish-two", &directory);
    assert!(
        second.contains("resumed status=Done"),
        "the second process resumed the run in flight:\n{second}"
    );
    assert!(
        second.contains("tool result present: true"),
        "the model was asked after both results:\n{second}"
    );
    let written = std::fs::read_to_string(&log).expect("the tool log");
    assert_eq!(written.matches("note: first").count(), 1, "the first call ran once: {written}");
    assert_eq!(written.matches("note: second").count(), 1, "the second call ran once: {written}");
    assert_eq!(lines(&log), 2, "two calls, each exactly once across both processes");
    let stored = std::fs::read_to_string(directory.join("store").join("offline.json"))
        .expect("the store has the conversation");
    assert!(!stored.contains("\"run\""), "the finished run is cleared");
}

#[test]
fn finishing_a_turn_that_was_never_started_says_so_by_doing_all_of_it_once() {
    let directory = a_directory("no-half");

    // No `__offline-half` first: the store is empty, so this process both starts and
    // finishes the turn — one tool batch, in the process that made it.
    let output = a_half("__offline-finish", &directory);
    assert!(
        output.contains("started status=Done model_calls=2 tool_batches=1"),
        "a turn with a tool call takes two model calls and one tool batch:\n{output}"
    );
    assert_eq!(lines(&directory.join("tools.log")), 1, "the tool ran once");
}
