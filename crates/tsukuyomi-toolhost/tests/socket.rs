//! A tool host on a socket: the greeting, the token beside it, both conventions.
//!
//! The server here is a mock — the real host is the pots gateway — but it speaks the frames
//! of `src/core/env-rpc.ts` verbatim, so what this proves is that the client's half of that
//! wire is right: the token from `<socket>.token` goes in the greeting, the protocol is
//! echoed back, a call and its answer meet by number, and a refused call is an error rather
//! than a `null` result.

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tsukuyomi_core::ToolHost;
use tsukuyomi_toolhost::{Hello, SocketToolHost};

const TIMEOUT: Duration = Duration::from_secs(10);

fn a_socket_path(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!("tsukuyomi-toolhost-{}", std::process::id()));
    std::fs::create_dir_all(&directory).expect("a temporary directory");
    directory.join(name)
}

/// One connection of the mock host: greet, then answer `tool.list` and `tool.call`.
async fn serve(stream: UnixStream, expected_token: String) {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();

    let hello = lines.next_line().await.expect("a read").expect("a hello");
    let hello: serde_json::Value = serde_json::from_str(&hello).expect("hello is json");
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["protocol"], 1);
    assert_eq!(
        hello["token"],
        expected_token.as_str(),
        "the token beside the socket"
    );

    let welcome = serde_json::json!({
        "type": "welcome",
        "protocol": 1,
        "uid": 700,
        "pots": "0.0.0-test",
        "commands": ["exec", "tool.list", "tool.call"],
    });
    write
        .write_all(format!("{welcome}\n").as_bytes())
        .await
        .expect("a write");

    while let Some(line) = lines.next_line().await.expect("a read") {
        let call: serde_json::Value = serde_json::from_str(&line).expect("a call is json");
        let id = call["id"].clone();
        let answer = match call["method"].as_str().expect("a method") {
            "tool.list" => serde_json::json!({
                "type": "result",
                "id": id,
                "ok": true,
                "value": [{
                    "name": "echo",
                    "description": "say what it is given",
                    "parameters": {"type": "object", "properties": {"text": {"type": "string"}}},
                }],
            }),
            "tool.call" => {
                assert_eq!(call["args"]["name"], "echo");
                if call["args"]["arguments"]["text"] == "explode" {
                    serde_json::json!({
                        "type": "result",
                        "id": id,
                        "ok": false,
                        "error": {"kind": "execution", "code": "other", "message": "it exploded"},
                    })
                } else {
                    serde_json::json!({
                        "type": "result",
                        "id": id,
                        "ok": true,
                        "value": {"said": call["args"]["arguments"]["text"]},
                    })
                }
            }
            other => panic!("a method the mock does not serve: {other}"),
        };
        write
            .write_all(format!("{answer}\n").as_bytes())
            .await
            .expect("a write");
    }
}

#[tokio::test]
async fn a_tool_list_and_a_tool_call_cross_the_socket() {
    let socket = a_socket_path("tools.sock");
    let token = "a-token-only-the-owner-can-read".to_string();
    std::fs::write(format!("{}.token", socket.display()), format!("{token}\n"))
        .expect("a token file");

    let listener = UnixListener::bind(&socket).expect("a socket");
    // `accept` has to be awaited *inside* the spawned task: `#[tokio::test]` is a
    // current-thread runtime, so awaiting the accept here would park the only task there is,
    // and the client's own connect would never be reached.
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        serve(stream, token).await;
    });

    let host = SocketToolHost::connect(&socket, Hello::default())
        .await
        .expect("the host connects");

    let definitions = host.definitions().await.expect("the tools");
    assert_eq!(definitions.len(), 1);
    assert_eq!(definitions[0].name, "echo");

    let result = host
        .execute("echo", &serde_json::json!({"text": "hello"}))
        .await
        .expect("the call");
    assert_eq!(result["said"], "hello");

    let failure = host
        .execute("echo", &serde_json::json!({"text": "explode"}))
        .await
        .expect_err("a refused call is an error");
    assert!(
        failure.to_string().contains("it exploded"),
        "the host's message reaches the caller: {failure}"
    );

    // The mock's loop ends at end of input, so the client has to hang up before the server
    // task can finish: waiting on it with `host` still alive waits for a close the test is
    // itself holding open.
    drop(host);
    server.await.expect("the server ends");
    let _ = std::fs::remove_file(&socket);
    let _ = std::fs::remove_file(format!("{}.token", socket.display()));
}

#[tokio::test]
async fn a_host_that_does_not_greet_with_the_protocol_is_refused() {
    let socket = a_socket_path("wrong-protocol.sock");
    let listener = UnixListener::bind(&socket).expect("a socket");
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let _ = lines.next_line().await;
        write
            .write_all(b"{\"type\":\"welcome\",\"protocol\":99,\"uid\":700,\"pots\":\"x\",\"commands\":[]}\n")
            .await
            .expect("a write");
        // Hold the connection open so the client's error is the protocol, not a close.
        tokio::time::sleep(TIMEOUT).await;
    });

    let error = match SocketToolHost::connect(&socket, Hello::default()).await {
        Ok(_) => panic!("a host speaking another protocol must be refused"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("protocol 99"),
        "the refusal names the protocol: {error}"
    );
    let _ = std::fs::remove_file(&socket);
}

#[tokio::test]
async fn a_missing_token_is_sent_as_no_token() {
    let socket = a_socket_path("no-token.sock");
    let listener = UnixListener::bind(&socket).expect("a socket");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let hello = lines.next_line().await.expect("a read").expect("a hello");
        let hello: serde_json::Value = serde_json::from_str(&hello).expect("hello is json");
        assert!(
            hello.get("token").is_none(),
            "no token file, no token field"
        );
        write
            .write_all(b"{\"type\":\"welcome\",\"protocol\":1,\"uid\":700,\"pots\":\"x\",\"commands\":[]}\n")
            .await
            .expect("a write");
    });

    SocketToolHost::connect(&socket, Hello::default())
        .await
        .expect("the host connects without a token");
    server.await.expect("the server ends");
    let _ = std::fs::remove_file(&socket);
}

#[tokio::test]
async fn a_catalog_in_the_greeting_is_used_without_asking_for_it() {
    let socket = a_socket_path("catalog.sock");
    let listener = UnixListener::bind(&socket).expect("a socket");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a connection");
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let _ = lines.next_line().await;
        write
            .write_all(
                b"{\"type\":\"welcome\",\"protocol\":1,\"uid\":700,\"pots\":\"x\",\"commands\":[\"tool.call\"],\"host_name\":\"kikuri\",\"tools\":[{\"name\":\"read\",\"description\":\"read a file\",\"parameters\":{\"type\":\"object\"}}]}\n",
            )
            .await
            .expect("a write");
        // A client that asks for the catalog anyway proves the greeting was not used.
        if let Some(line) = lines.next_line().await.expect("a read") {
            panic!("the client asked for what the greeting carried: {line}");
        }
    });

    let host = SocketToolHost::connect(&socket, Hello::default())
        .await
        .expect("the host connects");
    let definitions = host.definitions().await.expect("the tools");
    assert_eq!(definitions.len(), 1);
    assert_eq!(definitions[0].name, "read");

    drop(host);
    server.await.expect("the server ends");
    let _ = std::fs::remove_file(&socket);
}
