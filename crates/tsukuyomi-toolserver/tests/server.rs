//! The server end to end: a real socket, a real client, and the wire between them.
//!
//! The directories are under `/var/tmp` on purpose: `/tmp` is a small tmpfs on some hosts,
//! and a test that writes a file and binds a socket should not be what fills it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tsukuyomi_core::ToolHost;
use tsukuyomi_toolhost::{Connection, Hello, SocketToolHost};
use tsukuyomi_toolserver::Server;

const TIMEOUT: Duration = Duration::from_secs(30);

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

/// A directory of this test's own, under `/var/tmp`.
fn scratch(name: &str) -> Scratch {
    let directory = PathBuf::from("/var/tmp").join(format!(
        "tsukuyomi-toolserver-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    Scratch(directory)
}

/// Start a server on `socket` and wait until it is listening.
async fn serve(socket: &Path, host_name: &str) -> tokio::task::JoinHandle<()> {
    let server = Server::new(host_name);
    let serving = socket.to_path_buf();
    let task = tokio::spawn(async move {
        let _ = server.serve_unix(&serving).await;
    });
    for _ in 0..500 {
        if socket.exists() {
            return task;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the server never listened on {}", socket.display());
}

#[tokio::test]
async fn a_socket_greets_names_its_host_and_reads_a_file() {
    let directory = scratch("socket");
    let socket = directory.join("tools.sock");
    let file = directory.join("notes.txt");
    std::fs::write(&file, "the first line\nthe second line\n").expect("a file");

    let server = serve(&socket, "test-host").await;
    let connection = Connection::connect(
        &socket,
        Hello {
            cwd: Some(directory.display().to_string()),
            bot: Some("kaguya".to_string()),
            ..Hello::default()
        },
    )
    .await
    .expect("the host greets");
    assert_eq!(
        connection.welcome().host_name.as_deref(),
        Some("test-host"),
        "the greeting names the host"
    );
    assert!(
        connection
            .welcome()
            .tools
            .iter()
            .any(|tool| tool.name == "read"),
        "the greeting carries the catalog"
    );

    let host = SocketToolHost::connect(
        &socket,
        Hello {
            cwd: Some(directory.display().to_string()),
            ..Hello::default()
        },
    )
    .await
    .expect("a tool host");
    let tools = host.definitions().await.expect("the catalog");
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert_eq!(
        names,
        ["read", "write", "edit", "grep", "find", "bash", "python_codemode"]
    );

    // Relative to the cwd the greeting named, as the client sees it.
    let text = host
        .execute("read", &json!({"path": "notes.txt"}))
        .await
        .expect("a read");
    assert_eq!(text, json!("the first line\nthe second line"));

    // And a call over the plain connection, which is what the wire looks like.
    let listed = connection
        .call("tool.list", None, TIMEOUT)
        .await
        .expect("tool.list");
    assert_eq!(listed.as_array().map(Vec::len), Some(7));

    drop(host);
    server.abort();
}

#[tokio::test]
async fn a_client_speaking_another_protocol_is_refused_with_both_versions() {
    let directory = scratch("protocol");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, "test-host").await;

    let token = std::fs::read_to_string(tsukuyomi_toolserver::server::token_path(&socket))
        .expect("the token beside the socket");
    let stream = UnixStream::connect(&socket).await.expect("a connection");
    let (read, mut write) = stream.into_split();
    write
        .write_all(
            format!(
                "{}\n",
                json!({"type": "hello", "protocol": 99, "token": token.trim()})
            )
            .as_bytes(),
        )
        .await
        .expect("a hello");

    let mut lines = BufReader::new(read).lines();
    let answer = lines.next_line().await.expect("a read").expect("an answer");
    let answer: Value = serde_json::from_str(&answer).expect("json");
    assert_eq!(answer["type"], "bye");
    let reason = answer["reason"].as_str().expect("a reason");
    assert!(
        reason.contains("speaks protocol 1") && reason.contains("client 99"),
        "the refusal names both versions: {reason}"
    );

    server.abort();
}

#[tokio::test]
async fn a_client_without_the_token_is_refused() {
    let directory = scratch("token");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, "test-host").await;

    let stream = UnixStream::connect(&socket).await.expect("a connection");
    let (read, mut write) = stream.into_split();
    write
        .write_all(b"{\"type\":\"hello\",\"protocol\":1}\n")
        .await
        .expect("a hello");
    let mut lines = BufReader::new(read).lines();
    let answer: Value =
        serde_json::from_str(&lines.next_line().await.expect("a read").expect("an answer"))
            .expect("json");
    assert_eq!(answer["type"], "bye");
    assert_eq!(answer["reason"], "not the owner of this socket");

    server.abort();
}

#[tokio::test]
async fn a_stdio_client_round_trips_without_a_socket() {
    use std::process::Stdio;
    use tokio::process::Command;

    let directory = scratch("stdio");
    let file = directory.join("hello.txt");
    std::fs::write(&file, "over stdio\n").expect("a file");

    let mut child = Command::new(env!("CARGO_BIN_EXE_tsukuyomi-toolserver"))
        .args(["--stdio", "--host", "stdio-host"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("the server starts");
    let mut stdin = child.stdin.take().expect("a stdin");
    let stdout = child.stdout.take().expect("a stdout");
    let mut lines = BufReader::new(stdout).lines();

    stdin
        .write_all(
            format!(
                "{}\n",
                json!({"type": "hello", "protocol": 1, "cwd": directory.display().to_string()})
            )
            .as_bytes(),
        )
        .await
        .expect("a hello");
    let welcome: Value =
        serde_json::from_str(&lines.next_line().await.expect("a read").expect("a welcome"))
            .expect("json");
    assert_eq!(welcome["type"], "welcome");
    assert_eq!(welcome["host_name"], "stdio-host", "no token, and named");
    assert_eq!(welcome["protocol"], 1);

    stdin
        .write_all(
            format!(
                "{}\n",
                json!({
                    "type": "call",
                    "id": 7,
                    "method": "tool.call",
                    "args": {"name": "read", "arguments": {"path": "hello.txt"}},
                })
            )
            .as_bytes(),
        )
        .await
        .expect("a call");
    let result: Value =
        serde_json::from_str(&lines.next_line().await.expect("a read").expect("a result"))
            .expect("json");
    assert_eq!(result["id"], 7);
    assert_eq!(result["ok"], true);
    assert_eq!(result["value"], json!("over stdio"));

    // A bash call answers with the established shape, and its output arrived as events first.
    stdin
        .write_all(
            format!(
                "{}\n",
                json!({
                    "type": "call",
                    "id": 8,
                    "method": "tool.call",
                    "args": {"name": "bash", "arguments": {"command": "echo one; echo two"}},
                })
            )
            .as_bytes(),
        )
        .await
        .expect("a call");
    let mut events = 0;
    let result = loop {
        let frame: Value =
            serde_json::from_str(&lines.next_line().await.expect("a read").expect("a frame"))
                .expect("json");
        match frame["type"].as_str() {
            Some("event") => {
                assert_eq!(frame["id"], 8);
                assert_eq!(frame["event"], "output");
                events += 1;
            }
            Some("result") => break frame,
            other => panic!("a frame this test does not take: {other:?}"),
        }
    };
    assert!(
        events > 0,
        "the command's output streamed before the answer"
    );
    assert_eq!(result["value"]["exitCode"], 0);
    assert_eq!(result["value"]["truncated"], false);
    assert_eq!(result["value"]["output"], "one\ntwo\n");

    drop(stdin);
    let _ = tokio::time::timeout(TIMEOUT, child.wait()).await;
}

#[tokio::test]
async fn a_cancelled_call_answers_aborted_and_stops_its_command() {
    let directory = scratch("cancel");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, "test-host").await;

    let stream = UnixStream::connect(&socket).await.expect("a connection");
    let (read, mut write) = stream.into_split();
    let token = std::fs::read_to_string(tsukuyomi_toolserver::server::token_path(&socket))
        .expect("the token");
    write
        .write_all(
            format!(
                "{}\n",
                json!({"type": "hello", "protocol": 1, "token": token.trim()})
            )
            .as_bytes(),
        )
        .await
        .expect("a hello");
    let mut lines = BufReader::new(read).lines();
    let _ = lines.next_line().await.expect("the greeting");

    write
        .write_all(
            format!(
                "{}\n",
                json!({
                    "type": "call",
                    "id": 3,
                    "method": "tool.call",
                    "args": {"name": "bash", "arguments": {"command": "echo started; sleep 60"}},
                })
            )
            .as_bytes(),
        )
        .await
        .expect("a call");
    // Wait for the command to be running before stopping it.
    loop {
        let frame: Value =
            serde_json::from_str(&lines.next_line().await.expect("a read").expect("a frame"))
                .expect("json");
        if frame["type"] == "event" {
            break;
        }
    }
    write
        .write_all(b"{\"type\":\"cancel\",\"id\":3}\n")
        .await
        .expect("a cancel");

    let result = loop {
        let frame: Value =
            serde_json::from_str(&lines.next_line().await.expect("a read").expect("a frame"))
                .expect("json");
        if frame["type"] == "result" {
            break frame;
        }
    };
    assert_eq!(result["id"], 3);
    assert_eq!(result["ok"], false);
    assert_eq!(result["error"]["code"], "aborted");

    server.abort();
}

#[tokio::test]
async fn a_stdio_client_that_closes_its_input_still_gets_its_answers() {
    use std::process::Stdio;
    use tokio::process::Command;

    let directory = scratch("half-close");
    let mut child = Command::new(env!("CARGO_BIN_EXE_tsukuyomi-toolserver"))
        .args(["--stdio", "--host", "stdio-host"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("the server starts");
    let mut stdin = child.stdin.take().expect("a stdin");
    let stdout = child.stdout.take().expect("a stdout");
    let mut lines = BufReader::new(stdout).lines();

    // Everything the client has to say, in one go, then the end of its input: this is what
    // `ssh <host> tsukuyomi-toolserver --stdio` looks like from behind a pipe.
    stdin
        .write_all(
            format!(
                "{}\n{}\n",
                json!({"type": "hello", "protocol": 1, "cwd": directory.display().to_string()}),
                json!({
                    "type": "call",
                    "id": 11,
                    "method": "tool.call",
                    "args": {"name": "bash", "arguments": {"command": "echo answered"}},
                }),
            )
            .as_bytes(),
        )
        .await
        .expect("a hello and a call");
    drop(stdin);

    let mut welcome = false;
    let result = loop {
        let Some(line) = lines.next_line().await.expect("a read") else {
            panic!("the server closed before answering");
        };
        let frame: Value = serde_json::from_str(&line).expect("json");
        match frame["type"].as_str() {
            Some("welcome") => welcome = true,
            Some("event") => {}
            Some("result") => break frame,
            other => panic!("a frame this test does not take: {other:?}"),
        }
    };
    assert!(welcome, "the client was greeted");
    assert_eq!(result["id"], 11);
    assert_eq!(result["value"]["output"], "answered\n");

    let _ = tokio::time::timeout(TIMEOUT, child.wait()).await;
}

#[tokio::test]
async fn the_greeting_lists_pots_environment_methods_beside_the_tools() {
    let directory = scratch("commands");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, "test-host").await;

    let connection = Connection::connect(&socket, Hello::default())
        .await
        .expect("the host greets");
    let commands = &connection.welcome().commands;
    for method in [
        "tool.list",
        "tool.call",
        "exec",
        "readTextFile",
        "listDir",
        "watch",
    ] {
        assert!(
            commands.iter().any(|command| command == method),
            "welcome lists {method}: {commands:?}"
        );
    }
    assert!(
        commands.len() >= 32,
        "the two tool methods and pots' thirty: {commands:?}"
    );

    drop(connection);
    server.abort();
}
