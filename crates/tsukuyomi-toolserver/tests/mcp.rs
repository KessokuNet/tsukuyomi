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
        }, {
            "name": "list_currencies",
            "description": "list the currencies",
            "inputSchema": {"type": "object", "properties": {}},
        }]}})
    elif method == "tools/call":
        arguments = message["params"].get("arguments") or {}
        if message["params"].get("name") == "list_currencies":
            text = "currencies: USD, EUR, JPY"
        else:
            text = "echo: " + str(arguments.get("text"))
        send({"jsonrpc": "2.0", "id": identifier, "result": {
            "content": [{"type": "text", "text": text}],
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
        bearer_token_env: None,
        bearer_token_file: None,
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
async fn a_codemode_script_calls_a_dotted_mcp_tool_by_its_flattened_name() {
    // Regression (live on kaguya, 2026-12-14): through python_codemode,
    // `tools.frankfurter_list_currencies({})` failed with "no such tool:
    // frankfurter_list_currencies" while the direct dotted call worked.
    // Provider tool-name grammars forbid dots, so a model flattening
    // `<server>.<tool>` writes `<server>_<tool>` — and nothing resolved it
    // back to the registered name. `list_currencies` keeps its own
    // underscore, as real MCP tool names do, so only the first split is
    // the registered one.
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
        || !std::path::Path::new("/usr/bin/python3").exists()
    {
        eprintln!("no python3 on this host: the codemode dotted-name test is skipped");
        return;
    }

    let (_directory, config) = fake("codemode-flattened");
    let host = Arc::new(McpHost::connect(&[config]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));
    let session = Session::new("/var/tmp");

    // The registry resolves the flattened spelling at dispatch...
    let direct = registry
        .call("fake_list_currencies", &json!({}), &session, None)
        .await
        .expect("the flattened name resolves");
    assert_eq!(
        direct,
        Value::String("currencies: USD, EUR, JPY".to_string())
    );

    // ...and through a real python_codemode script (the executor path):
    // the bridge sends the flattened name verbatim and the registry,
    // the one place that knows the real names, resolves it.
    let answer = registry
        .call(
            "python_codemode",
            &json!({"code": "return tools.fake_list_currencies({})", "timeout": 10}),
            &session,
            None,
        )
        .await
        .expect("the codemode script runs");
    assert_eq!(
        answer,
        Value::String("currencies: USD, EUR, JPY".to_string())
    );
}

#[tokio::test]
async fn a_codemode_script_calls_a_dotted_mcp_tool_by_namespace() {
    // Regression (live on kaguya, 2026-12-14): the namespace spelling
    // `tools.frankfurter.list_currencies({})` failed with "'function'
    // object has no attribute 'list_currencies'" — the runner handed back
    // a flat callable for the server name, and a function has no tools.
    // A known server prefix is now a namespace whose attributes send the
    // full dotted name.
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
        || !std::path::Path::new("/usr/bin/python3").exists()
    {
        eprintln!("no python3 on this host: the codemode namespace test is skipped");
        return;
    }

    let (_directory, config) = fake("codemode-namespace");
    let host = Arc::new(McpHost::connect(&[config]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));
    let session = Session::new("/var/tmp");

    let answer = registry
        .call(
            "python_codemode",
            &json!({"code": "return tools.fake.list_currencies({})", "timeout": 10}),
            &session,
            None,
        )
        .await
        .expect("the codemode script runs");
    assert_eq!(
        answer,
        Value::String("currencies: USD, EUR, JPY".to_string())
    );
}

#[tokio::test]
async fn a_server_that_will_not_start_is_left_out_and_nothing_else_fails() {
    let broken = McpServerConfig {
        name: "broken".to_string(),
        command: Some("definitely-not-a-program-on-this-host".to_string()),
        args: Vec::new(),
        env: BTreeMap::new(),
        url: None,
        bearer_token_env: None,
        bearer_token_file: None,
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

/// One HTTP connection to the fake endpoint below: read one request (headers, then
/// the body its `content-length` names), note the `Authorization` it carried, and
/// answer it as a stateless streamable-HTTP MCP server answers — JSON for
/// `initialize` and `tools/list`, one SSE event for `tools/call`, `202` for a
/// notification. The bearer token in the config is what the test is really about:
/// the fake records it, and the test asserts on it.
async fn fake_http_connection(
    mut stream: tokio::net::TcpStream,
    authorizations: Arc<std::sync::Mutex<Vec<String>>>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buffer = Vec::new();
    let header_end = loop {
        if buffer.len() >= 4
            && let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n")
        {
            break position;
        }
        let mut chunk = [0u8; 1024];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut content_length = 0usize;
    let mut authorization = None;
    for line in headers.lines().skip(1) {
        if let Some((name, value)) = line.split_once(':') {
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => content_length = value.trim().parse().unwrap_or(0),
                "authorization" => authorization = Some(value.trim().to_string()),
                _ => {}
            }
        }
    }
    let body_start = header_end + 4;
    while buffer.len() < body_start + content_length {
        let mut chunk = [0u8; 1024];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    }
    let body_end = (body_start + content_length).min(buffer.len());
    let body = &buffer[body_start..body_end];
    let message: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    if let Some(token) = authorization {
        authorizations
            .lock()
            .expect("the recorded authorizations")
            .push(token);
    }

    let identifier = message.get("id").cloned();
    let response = match (message.get("method").and_then(Value::as_str), identifier) {
        (_, None) => {
            "HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
        }
        (Some("initialize"), Some(identifier)) => {
            let version = message
                .pointer("/params/protocolVersion")
                .cloned()
                .unwrap_or_else(|| json!("2025-06-18"));
            http_json(&json!({
                "jsonrpc": "2.0", "id": identifier, "result": {
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fake-http", "version": "0"},
                }
            }))
        }
        (Some("tools/list"), Some(identifier)) => http_json(&json!({
            "jsonrpc": "2.0", "id": identifier, "result": {"tools": [{
                "name": "echo",
                "description": "say it back",
                "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
            }]}
        })),
        (Some("tools/call"), Some(identifier)) => {
            let text = message
                .pointer("/params/arguments/text")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let event = json!({
                "jsonrpc": "2.0", "id": identifier, "result": {
                    "content": [{"type": "text", "text": format!("echo: {text}")}],
                }
            });
            format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\ndata: {event}\n\n"
            )
        }
        (_, Some(identifier)) => http_json(&json!({
            "jsonrpc": "2.0", "id": identifier,
            "error": {"code": -32601, "message": "no such method"}
        })),
    };
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

/// A JSON response carried on one connection that then closes.
fn http_json(message: &Value) -> String {
    let body = message.to_string();
    format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn an_http_mcp_server_is_listed_and_called_through_the_registry() {
    let directory = scratch("http");
    let token_file = directory.join("token.txt");
    std::fs::write(&token_file, "http-test-token\n").expect("a token file");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a listener on loopback");
    let address = listener.local_addr().expect("the listener's address");
    let authorizations = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&authorizations);
    let serving = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let recorded = Arc::clone(&recorded);
                    tokio::spawn(async move { fake_http_connection(stream, recorded).await });
                }
                Err(_) => break,
            }
        }
    });

    let http = McpServerConfig {
        name: "remote".to_string(),
        command: None,
        args: Vec::new(),
        env: BTreeMap::new(),
        url: Some(format!("http://{address}/mcp")),
        bearer_token_env: None,
        bearer_token_file: Some(token_file),
    };
    let host = Arc::new(McpHost::connect(&[http]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));

    let tools = registry.definitions();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert!(
        names.contains(&"remote.echo"),
        "the HTTP server's tool is advertised under its prefix: {names:?}"
    );
    let echo = tools
        .iter()
        .find(|tool| tool.name == "remote.echo")
        .expect("the echo tool");
    assert_eq!(echo.description, "say it back");
    assert_eq!(echo.parameters["required"], json!(["text"]));

    let session = Session::new("/var/tmp");
    let answer = registry
        .call("remote.echo", &json!({"text": "hi"}), &session, None)
        .await
        .expect("a proxied call");
    assert_eq!(answer, Value::String("echo: hi".to_string()));

    let authorizations = authorizations.lock().expect("the recorded authorizations");
    assert!(
        !authorizations.is_empty()
            && authorizations
                .iter()
                .all(|seen| seen == "Bearer http-test-token"),
        "every request carried the token the config named by file: {authorizations:?}"
    );
    drop(authorizations);
    serving.abort();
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

/// The names in a `tool.list` answer.
fn listed_tool_names(listed: &Value) -> Vec<String> {
    listed
        .as_array()
        .expect("tool.list answers a list")
        .iter()
        .map(|tool| tool["name"].as_str().expect("a name").to_string())
        .collect()
}

#[tokio::test]
async fn a_reload_swaps_the_catalog_and_host_name_live_on_a_running_socket() {
    use std::time::Duration;
    use tsukuyomi_toolhost::{Connection, Hello};
    use tsukuyomi_toolserver::{Config, Server};

    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("no python3 on this host: the MCP reload test is skipped");
        return;
    }

    let socket_dir = scratch("reload-socket");
    let socket = socket_dir.join("tools.sock");
    let server = Server::new("before");
    let reloading = server.clone();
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
    assert_eq!(
        connection.welcome().host_name.as_deref(),
        Some("before"),
        "the greeting names the host as it was"
    );
    let listed = connection
        .call("tool.list", None, Duration::from_secs(30))
        .await
        .expect("tool.list");
    assert!(
        !listed_tool_names(&listed).contains(&"fake.echo".to_string()),
        "no MCP server, no fake.echo: {:?}",
        listed_tool_names(&listed)
    );

    // The reload the signal watcher performs: connect the fake server and swap it in
    // under a new host name, on the socket already being served.
    let (_directory, mcp_config) = fake("reload");
    let config = Config {
        host_name: None,
        socket: None,
        mcp: vec![mcp_config],
    };
    reloading
        .reload_from_config(&config, Some("after".to_string()))
        .await;

    // The connection greeted before the reload is still coherent: it lists and calls
    // the new catalog, though its welcome was the old one.
    let listed = connection
        .call("tool.list", None, Duration::from_secs(30))
        .await
        .expect("tool.list after the reload");
    assert!(
        listed_tool_names(&listed).contains(&"fake.echo".to_string()),
        "the reload added fake.echo to the live catalog: {:?}",
        listed_tool_names(&listed)
    );
    let answer = connection
        .call(
            "tool.call",
            Some(json!({"name": "fake.echo", "arguments": {"text": "hi"}})),
            Duration::from_secs(30),
        )
        .await
        .expect("a call to the reloaded server's tool");
    assert_eq!(answer, json!("echo: hi"));

    // A new connection is greeted as the host now is.
    let reconnected = Connection::connect(&socket, Hello::default())
        .await
        .expect("the host greets again");
    assert_eq!(
        reconnected.welcome().host_name.as_deref(),
        Some("after"),
        "the greeting names the reloaded host"
    );
    let greeted: Vec<String> = reconnected
        .welcome()
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();
    assert!(
        greeted.contains(&"fake.echo".to_string()),
        "the greeting carries the reloaded catalog: {greeted:?}"
    );
    drop(reconnected);

    // Removal works the same way: an empty config reloads back to the built-ins, and
    // a `None` host name leaves the current one standing.
    reloading.reload_from_config(&Config::default(), None).await;
    let listed = connection
        .call("tool.list", None, Duration::from_secs(30))
        .await
        .expect("tool.list after the removal");
    assert_eq!(
        listed_tool_names(&listed),
        [
            "read",
            "write",
            "edit",
            "grep",
            "find",
            "bash",
            "python_codemode"
        ],
        "the catalog is the built-ins again"
    );
    let reconnected = Connection::connect(&socket, Hello::default())
        .await
        .expect("the host greets after the removal");
    assert_eq!(
        reconnected.welcome().host_name.as_deref(),
        Some("after"),
        "a reload with no host name keeps the standing one"
    );
    drop(reconnected);

    drop(connection);
    task.abort();
}
