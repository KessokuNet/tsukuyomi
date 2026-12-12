//! Per-host MCP servers: a child process this host starts, its tools advertised as
//! `<server>.<tool>`, and a call proxied to it.
//!
//! The server is a dozen lines of Python speaking MCP's own JSON-RPC on stdin and stdout, so
//! the test proves the client half against something that is not the client half — and it
//! needs no network and no package manager to do it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use tsukuyomi_toolserver::config::McpServerConfig;
use tsukuyomi_toolserver::mcp::McpHost;
use tsukuyomi_toolserver::{Registry, Session};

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
        PathBuf::from("/var/tmp").join(format!("tsukuyomi-mcp-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).expect("a scratch directory");
    Scratch(directory)
}

/// The fake server's config, and the directory it lives in: the directory has to outlive the
/// child that runs the script in it, so it is returned with the config.
fn fake(name: &str) -> (Scratch, McpServerConfig) {
    let directory = scratch(name);
    let script = directory.join("server.py");
    std::fs::write(&script, FAKE_SERVER).expect("a server");
    let config = McpServerConfig {
        name: "fake".to_string(),
        command: Some("python3".to_string()),
        args: vec![script.display().to_string()],
        env: BTreeMap::new(),
        url: None,
    };
    (directory, config)
}

#[tokio::test]
async fn an_mcp_child_is_started_and_its_tools_proxied() {
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("no python3 on this host: the MCP child test is skipped");
        return;
    }

    let (_directory, config) = fake("fake");
    let host = Arc::new(McpHost::connect(&[config]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));

    let tools = registry.definitions();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert!(
        names.contains(&"fake.echo"),
        "the server's tool is advertised under its prefix: {names:?}"
    );
    let echo = tools
        .iter()
        .find(|tool| tool.name == "fake.echo")
        .expect("the echo tool");
    assert_eq!(echo.description, "say it back");
    assert_eq!(echo.parameters["required"], json!(["text"]));

    let session = Session::new("/var/tmp");
    let answer = registry
        .call("fake.echo", &json!({"text": "hi"}), &session, None)
        .await
        .expect("a proxied call");
    assert_eq!(answer, Value::String("echo: hi".to_string()));
}

#[tokio::test]
async fn a_server_that_will_not_start_is_left_out_and_nothing_else_fails() {
    let broken = McpServerConfig {
        name: "broken".to_string(),
        command: Some("definitely-not-a-program-on-this-host".to_string()),
        args: Vec::new(),
        env: BTreeMap::new(),
        url: None,
    };
    let host = McpHost::connect(&[broken]).await;
    assert!(
        host.definitions().is_empty(),
        "the catalog is what is there"
    );

    let registry = Registry::builtin().with_mcp(Arc::new(host));
    let builtin_count = Registry::builtin().definitions().len();
    assert_eq!(
        registry.definitions().len(),
        builtin_count,
        "the built-ins are unaffected, and the broken server added none"
    );
}

#[tokio::test]
async fn an_http_server_says_it_is_not_wired_yet() {
    let http = McpServerConfig {
        name: "exa".to_string(),
        command: None,
        args: Vec::new(),
        env: BTreeMap::new(),
        url: Some("https://mcp.example/mcp".to_string()),
    };
    let error = http.transport().expect("a transport");
    assert!(matches!(
        error,
        tsukuyomi_toolserver::config::Transport::Http { .. }
    ));
    let host = McpHost::connect(&[http]).await;
    assert!(host.definitions().is_empty(), "and it is not advertised");
}

#[tokio::test]
async fn the_greeting_carries_the_mcp_tools_too() {
    use std::time::Duration;
    use tsukuyomi_toolhost::{Connection, Hello};
    use tsukuyomi_toolserver::Server;

    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("no python3 on this host: the MCP greeting test is skipped");
        return;
    }

    let socket_dir = scratch("greeting-socket");
    let socket = socket_dir.join("tools.sock");
    let (_directory, config) = fake("greeting");
    let host = Arc::new(McpHost::connect(&[config]).await);
    let server = Server::new("test-host").with_registry(Registry::builtin().with_mcp(host));
    let serving = socket.clone();
    let task = tokio::spawn(async move {
        let _ = server.serve_unix(&serving).await;
    });
    for _ in 0..500 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let connection = Connection::connect(&socket, Hello::default())
        .await
        .expect("the host greets");
    let names: Vec<String> = connection
        .welcome()
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();
    assert!(
        names.contains(&"fake.echo".to_string()),
        "the greeting carries what the host really serves: {names:?}"
    );

    drop(connection);
    task.abort();
}
