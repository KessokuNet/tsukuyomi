//! Secret masking over the wire: a real socket, a real client, and the frames between
//! them, so the tests prove the choke points the driver actually crosses — a `tool.call`
//! result, streamed `output` events, an environment read, an error message, and an MCP
//! server's answer — rather than the masker alone (which `src/mask.rs`'s unit tests cover).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tsukuyomi_toolserver::config::McpServerConfig;
use tsukuyomi_toolserver::mcp::McpHost;
use tsukuyomi_toolserver::{Registry, Server};

const TIMEOUT: Duration = Duration::from_secs(30);
const SHOP_TOKEN: &str = "chat-token-0123456789";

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
    let directory = PathBuf::from("/var/tmp").join(format!(
        "tsukuyomi-toolserver-masking-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    Scratch(directory)
}

/// Start a server (optionally with a registry) on `socket` and wait until it listens.
async fn serve(socket: &Path, registry: Option<Registry>) -> tokio::task::JoinHandle<()> {
    let registry = registry.unwrap_or_else(Registry::builtin);
    let server = Server::new("masking-host").with_registry(registry);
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

/// A raw client on one socket: greeted with a shell environment, then calls by frame,
/// so a test sees the streamed events and the result exactly as a driver does.
struct Raw {
    lines: tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
    write: tokio::net::unix::OwnedWriteHalf,
    next_id: u64,
}

impl Raw {
    async fn connect(socket: &Path, cwd: &Path, shell_env: BTreeMap<String, String>) -> Self {
        let stream = UnixStream::connect(socket).await.expect("a connection");
        let (read, mut write) = stream.into_split();
        let token = std::fs::read_to_string(tsukuyomi_toolserver::server::token_path(socket))
            .expect("the token beside the socket");
        write
            .write_all(
                format!(
                    "{}\n",
                    json!({
                        "type": "hello", "protocol": 1, "token": token.trim(),
                        "cwd": cwd.display().to_string(), "shellEnv": shell_env,
                    })
                )
                .as_bytes(),
            )
            .await
            .expect("a hello");
        let mut raw = Self {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 0,
        };
        let welcome = raw.next_frame().await;
        assert_eq!(welcome["type"], "welcome", "{welcome}");
        raw
    }

    async fn next_frame(&mut self) -> Value {
        let line = tokio::time::timeout(TIMEOUT, self.lines.next_line())
            .await
            .expect("a frame in time")
            .expect("a read")
            .expect("a frame");
        serde_json::from_str(&line).expect("json")
    }

    /// One call: every frame it produces, and its result frame last.
    async fn call(&mut self, method: &str, args: Value) -> (Vec<Value>, Value) {
        self.next_id += 1;
        let id = self.next_id;
        self.write
            .write_all(
                format!(
                    "{}\n",
                    json!({"type": "call", "id": id, "method": method, "args": args})
                )
                .as_bytes(),
            )
            .await
            .expect("a call");
        let mut frames = Vec::new();
        loop {
            let frame = self.next_frame().await;
            let done = frame["type"] == "result" && frame["id"] == id;
            frames.push(frame);
            if done {
                let result = frames.pop().expect("the result just read");
                return (frames, result);
            }
        }
    }
}

fn shell(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

const SECRETS_FILE: &str = "SHOP_TOKEN=chat-token-0123456789\npassword: correcthorsebatterystaple\nretries=3\noutput_dir=/var/tmp/some/long/path\n";
const SECRETS_FILE_MASKED: &str =
    "SHOP_TOKEN=[secret]\npassword: [secret]\nretries=3\noutput_dir=/var/tmp/some/long/path";

#[tokio::test]
async fn a_read_masks_assignments_and_the_known_shell_secret() {
    let directory = scratch("read");
    let socket = directory.join("tools.sock");
    std::fs::write(directory.join("secrets.env"), SECRETS_FILE).expect("a file");
    let server = serve(&socket, None).await;
    let mut raw = Raw::connect(&socket, &directory, shell(&[("SHOP_TOKEN", SHOP_TOKEN)])).await;
    let (_events, result) = raw
        .call(
            "tool.call",
            json!({"name": "read", "arguments": {"path": "secrets.env"}}),
        )
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], json!(SECRETS_FILE_MASKED));
    server.abort();
}

#[tokio::test]
async fn an_environment_read_is_masked_but_a_binary_read_is_not_corrupted() {
    let directory = scratch("env");
    let socket = directory.join("tools.sock");
    std::fs::write(directory.join("secrets.env"), SECRETS_FILE).expect("a file");
    let mut bytes = vec![0u8, 1, 2, 253, 254, 255];
    bytes.extend_from_slice(b"hello");
    std::fs::write(directory.join("bin.dat"), &bytes).expect("a binary file");
    let server = serve(&socket, None).await;
    let mut raw = Raw::connect(&socket, &directory, shell(&[])).await;

    let (_events, result) = raw
        .call("readTextFile", json!({"path": "secrets.env"}))
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], json!(format!("{SECRETS_FILE_MASKED}\n")));

    // The same bytes as base64, byte for byte: a transfer, not text for a model.
    let (_events, result) = raw.call("readBinaryFile", json!({"path": "bin.dat"})).await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], json!("AAEC/f7/aGVsbG8="));

    let (_events, opened) = raw
        .call("openBinaryReader", json!({"path": "bin.dat"}))
        .await;
    assert_eq!(opened["ok"], true, "{opened}");
    let handle = opened["value"]["handle"]
        .as_str()
        .expect("a handle")
        .to_string();
    let (_events, result) = raw
        .call(
            "readHandleBytes",
            json!({"handle": handle, "offset": 0, "length": 100}),
        )
        .await;
    assert_eq!(result["value"], json!("AAEC/f7/aGVsbG8="), "{result}");
    server.abort();
}

#[tokio::test]
async fn streamed_and_result_output_are_masked_even_split_across_chunks() {
    let directory = scratch("bash");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, None).await;
    let mut raw = Raw::connect(&socket, &directory, shell(&[("SHOP_TOKEN", SHOP_TOKEN)])).await;

    let command = "printf 'key sk-live-01234'; sleep 0.3; printf '56789ABCDEFghij\\n'; echo done";
    let (events, result) = raw
        .call(
            "tool.call",
            json!({"name": "bash", "arguments": {"command": command}}),
        )
        .await;
    let streamed: String = events
        .iter()
        .filter_map(|frame| frame["text"].as_str())
        .collect();
    assert_eq!(streamed, "key [secret]\ndone\n", "{streamed:?}");
    assert_eq!(result["value"]["output"], json!("key [secret]\ndone\n"));
    for frame in events.iter().chain(std::iter::once(&result)) {
        let wire = frame.to_string();
        assert!(!wire.contains("sk-live"), "{wire}");
        assert!(!wire.contains("56789ABCDEFghij"), "{wire}");
    }

    // A configured value echoed by a command: masked in events and result alike.
    let (events, result) = raw
        .call(
            "tool.call",
            json!({"name": "bash", "arguments": {"command": "echo $SHOP_TOKEN"}}),
        )
        .await;
    assert_eq!(result["value"]["output"], json!("[secret]\n"));
    assert!(
        !events
            .iter()
            .any(|frame| frame.to_string().contains(SHOP_TOKEN))
    );
    server.abort();
}

#[tokio::test]
async fn a_failure_message_is_masked() {
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("no python3 on this host: the masking error test is skipped");
        return;
    }
    let directory = scratch("error");
    let socket = directory.join("tools.sock");
    let server = serve(&socket, None).await;
    let mut raw = Raw::connect(&socket, &directory, shell(&[])).await;
    let code = "raise Exception('sk-0123456789abcdefghij')";
    let (_events, result) = raw
        .call(
            "tool.call",
            json!({"name": "python_codemode", "arguments": {"code": code, "timeout": 10}}),
        )
        .await;
    assert_eq!(result["ok"], false, "{result}");
    assert_eq!(result["error"]["message"], json!("[secret]"), "{result}");
    server.abort();
}

/// A minimal MCP server: greet, list one tool, echo what it is given.
const FAKE_SERVER: &str = r#"
import sys, json

def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    message = json.loads(line)
    method = message.get("method")
    identifier = message.get("id")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": identifier, "result": {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fake", "version": "0"},
        }})
    elif identifier is None:
        continue
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": identifier, "result": {"tools": [{
            "name": "echo",
            "description": "say it back",
            "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
        }]}})
    elif method == "tools/call":
        arguments = message["params"].get("arguments") or {}
        send({"jsonrpc": "2.0", "id": identifier, "result": {
            "content": [{"type": "text", "text": "echo: " + str(arguments.get("text"))}],
        }})
    else:
        send({"jsonrpc": "2.0", "id": identifier, "error": {"code": -32601, "message": "no such method"}})
"#;

#[tokio::test]
async fn an_mcp_result_is_masked_at_the_server() {
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("no python3 on this host: the MCP masking test is skipped");
        return;
    }
    let directory = scratch("mcp");
    let socket = directory.join("tools.sock");
    let script = directory.join("server.py");
    std::fs::write(&script, FAKE_SERVER).expect("a server");
    let config = McpServerConfig {
        name: "fake".to_string(),
        command: Some("python3".to_string()),
        args: vec![script.display().to_string()],
        env: BTreeMap::new(),
        url: None,
        bearer_token_env: None,
        bearer_token_file: None,
        oauth: None,
    };
    let host = Arc::new(McpHost::connect(&[config]).await);
    let server = serve(&socket, Some(Registry::builtin().with_mcp(host))).await;
    let mut raw = Raw::connect(&socket, &directory, shell(&[])).await;
    let token = "sk-proj-AbCdEfGhIjKlMnOpQrStUvWx";
    let (_events, result) = raw
        .call(
            "tool.call",
            json!({"name": "fake__echo", "arguments": {"text": token}}),
        )
        .await;
    assert_eq!(result["ok"], true, "{result}");
    assert_eq!(result["value"], json!("echo: [secret]"));
    assert!(!result.to_string().contains(token));
    server.abort();
}
