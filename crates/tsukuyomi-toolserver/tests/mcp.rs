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
use tsukuyomi_toolserver::config::{McpOAuthConfig, McpServerConfig, OAuthGrant};
use tsukuyomi_toolserver::mcp::McpHost;
use tsukuyomi_toolserver::oauth::{begin_login, finish_login};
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
        oauth: None,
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
        names.contains(&"fake__echo"),
        "the server's tool is advertised under its prefix: {names:?}"
    );
    let echo = tools
        .iter()
        .find(|tool| tool.name == "fake__echo")
        .expect("the echo tool");
    assert_eq!(echo.description, "say it back");
    assert_eq!(echo.parameters["required"], json!(["text"]));

    let session = Session::new("/var/tmp");
    let answer = registry
        .call("fake__echo", &json!({"text": "hi"}), &session, None)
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
        .call("fake__list_currencies", &json!({}), &session, None)
        .await
        .expect("the canonical name resolves");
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
            &json!({"code": "return tools.fake__list_currencies({})", "timeout": 10}),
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
        oauth: None,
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
        while let Ok((stream, _)) = listener.accept().await {
            let recorded = Arc::clone(&recorded);
            tokio::spawn(async move { fake_http_connection(stream, recorded).await });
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
        oauth: None,
    };
    let host = Arc::new(McpHost::connect(&[http]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));

    let tools = registry.definitions();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert!(
        names.contains(&"remote__echo"),
        "the HTTP server's tool is advertised under its prefix: {names:?}"
    );
    let echo = tools
        .iter()
        .find(|tool| tool.name == "remote__echo")
        .expect("the echo tool");
    assert_eq!(echo.description, "say it back");
    assert_eq!(echo.parameters["required"], json!(["text"]));

    let session = Session::new("/var/tmp");
    let answer = registry
        .call("remote__echo", &json!({"text": "hi"}), &session, None)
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
        names.contains(&"fake__echo".to_string()),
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
        !listed_tool_names(&listed).contains(&"fake__echo".to_string()),
        "no MCP server, no fake__echo: {:?}",
        listed_tool_names(&listed)
    );

    // The reload the signal watcher performs: connect the fake server and swap it in
    // under a new host name, on the socket already being served.
    let (_directory, mcp_config) = fake("reload");
    let config = Config {
        host_name: None,
        socket: None,
        mcp: vec![mcp_config],
        websocket: None,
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
        listed_tool_names(&listed).contains(&"fake__echo".to_string()),
        "the reload added fake__echo to the live catalog: {:?}",
        listed_tool_names(&listed)
    );
    let answer = connection
        .call(
            "tool.call",
            Some(json!({"name": "fake__echo", "arguments": {"text": "hi"}})),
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
        greeted.contains(&"fake__echo".to_string()),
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

// ---------------------------------------------------------------------------
// OAuth: one fake loopback endpoint playing authorization server (discovery,
// token) and MCP resource at once, dispatching on method + path. The token
// endpoint records every form body and Authorization header; the MCP
// endpoint records what it was called with and answers 401 +
// `WWW-Authenticate: Bearer` to anything but the one bearer token it accepts.

/// Every token request seen: its form body and any Authorization header.
type TokenRequests = Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;

#[derive(Clone)]
struct FakeOauth {
    base: String,
    accepted_bearer: String,
    token_requests: TokenRequests,
    mcp_authorizations: Arc<std::sync::Mutex<Vec<String>>>,
    cc_issued: Arc<std::sync::atomic::AtomicUsize>,
}

impl FakeOauth {
    fn token_requests(&self) -> Vec<(String, Option<String>)> {
        self.token_requests
            .lock()
            .expect("the token requests")
            .clone()
    }

    fn mcp_authorizations(&self) -> Vec<String> {
        self.mcp_authorizations
            .lock()
            .expect("the MCP authorizations")
            .clone()
    }
}

async fn start_fake_oauth(accepted_bearer: &str) -> (FakeOauth, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a listener on loopback");
    let address = listener.local_addr().expect("the listener's address");
    let fake = FakeOauth {
        base: format!("http://{address}"),
        accepted_bearer: accepted_bearer.to_string(),
        token_requests: Arc::new(std::sync::Mutex::new(Vec::new())),
        mcp_authorizations: Arc::new(std::sync::Mutex::new(Vec::new())),
        cc_issued: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let serving = fake.clone();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let fake = serving.clone();
            tokio::spawn(async move { fake_oauth_connection(stream, fake).await });
        }
    });
    (fake, task)
}

/// A JSON response with a status, on a connection that then closes.
fn http_json_status(status: u16, message: &Value) -> String {
    let reason = if status == 200 { "OK" } else { "Bad Request" };
    let body = message.to_string();
    format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// One form field decoded out of a token request body.
fn form_value(body: &str, key: &str) -> Option<String> {
    body.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=')?;
        (name == key).then(|| percent_decode(value))
    })
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or_default();
                match u8::from_str_radix(hex, 16) {
                    Ok(byte) => decoded.push(byte),
                    Err(_) => decoded.push(b'%'),
                }
                index += 3;
            }
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// The token endpoint's answer for one grant. Client-credentials grants are
/// numbered: the first token issued is `cc-token-1`, the next `cc-token-2`.
fn fake_token_response(fake: &FakeOauth, body: &str, authorization: Option<&str>) -> String {
    fake.token_requests
        .lock()
        .expect("the token requests")
        .push((body.to_string(), authorization.map(str::to_string)));
    let (status, value) = match form_value(body, "grant_type").as_deref() {
        Some("refresh_token") => (
            200,
            json!({
                "access_token": "fresh-access", "refresh_token": "fresh-refresh",
                "token_type": "Bearer", "expires_in": 3600, "scope": "mcp",
            }),
        ),
        Some("client_credentials") => {
            let issued = fake
                .cc_issued
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            (
                200,
                json!({
                    "access_token": format!("cc-token-{issued}"),
                    "token_type": "Bearer", "expires_in": 3600, "scope": "mcp",
                }),
            )
        }
        Some("authorization_code") => (
            200,
            json!({
                "access_token": "login-access", "refresh_token": "login-refresh",
                "token_type": "Bearer", "expires_in": 3600, "scope": "mcp offline_access",
            }),
        ),
        _ => (400, json!({"error": "unsupported_grant_type"})),
    };
    http_json_status(status, &value)
}

/// The MCP endpoint's answer to one JSON-RPC message, as the bearer fake above
/// answers it.
fn fake_mcp_response(body: &[u8]) -> String {
    let message: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let identifier = message.get("id").cloned();
    match (message.get("method").and_then(Value::as_str), identifier) {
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
                    "serverInfo": {"name": "fake-oauth", "version": "0"},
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
    }
}

/// One HTTP connection to the fake OAuth endpoint: read the request (headers,
/// then the body its content-length names), dispatch on method + path.
async fn fake_oauth_connection(mut stream: tokio::net::TcpStream, fake: FakeOauth) {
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
    let mut method = String::new();
    let mut target = String::new();
    let mut content_length = 0usize;
    let mut authorization: Option<String> = None;
    for (index, line) in headers.lines().enumerate() {
        if index == 0 {
            let mut parts = line.split_whitespace();
            method = parts.next().unwrap_or_default().to_string();
            target = parts.next().unwrap_or_default().to_string();
            continue;
        }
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
    let body = buffer[body_start..body_end].to_vec();
    let path = target.split('?').next().unwrap_or(&target).to_string();

    let response = match (method.as_str(), path.as_str()) {
        ("GET", path) if path.contains("oauth-protected-resource") => http_json(&json!({
            "resource": format!("{}/mcp", fake.base),
            "authorization_servers": [fake.base],
            "scopes_supported": ["mcp"],
        })),
        ("GET", path) if path.contains(".well-known") => http_json(&json!({
            "issuer": fake.base,
            "authorization_endpoint": format!("{}/authorize", fake.base),
            "token_endpoint": format!("{}/token", fake.base),
            "registration_endpoint": format!("{}/register", fake.base),
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic", "none"],
            "scopes_supported": ["mcp", "offline_access"],
            "response_types_supported": ["code"],
        })),
        ("GET", "/mcp") => {
            // Discovery probes the resource itself; the client opening a stream
            // is answered like the bearer fake answers anything unauthenticated
            // here with a plain refusal.
            if authorization.as_deref() == Some(fake.accepted_bearer.as_str()) {
                "HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .to_string()
            } else {
                "HTTP/1.1 405 Method Not Allowed\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    .to_string()
            }
        }
        ("POST", "/token") => fake_token_response(
            &fake,
            &String::from_utf8_lossy(&body),
            authorization.as_deref(),
        ),
        ("POST", "/mcp") => {
            if let Some(seen) = &authorization {
                fake.mcp_authorizations
                    .lock()
                    .expect("the MCP authorizations")
                    .push(seen.clone());
            }
            if authorization.as_deref() == Some(fake.accepted_bearer.as_str()) {
                fake_mcp_response(&body)
            } else {
                "HTTP/1.1 401 Unauthorized\r\nwww-authenticate: Bearer error=\"invalid_token\"\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
            }
        }
        _ => "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string(),
    };
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
}

/// An HTTP MCP server on an OAuth endpoint, for the tests below.
fn oauth_server(name: &str, url: String, oauth: McpOAuthConfig) -> McpServerConfig {
    McpServerConfig {
        name: name.to_string(),
        command: None,
        args: Vec::new(),
        env: BTreeMap::new(),
        url: Some(url),
        bearer_token_env: None,
        bearer_token_file: None,
        oauth: Some(oauth),
    }
}

/// OAuth authorization-code settings storing into `credentials_file`.
fn authorization_code_oauth(credentials_file: PathBuf) -> McpOAuthConfig {
    McpOAuthConfig {
        grant: OAuthGrant::AuthorizationCode,
        client_id: None,
        client_secret_env: None,
        client_secret_file: None,
        credentials_file: Some(credentials_file),
        redirect_uri: None,
        scopes: Vec::new(),
    }
}

/// Write a client secret where the config names it by file (the workspace
/// forbids `unsafe_code`, so no `set_var` in tests — the file source is the
/// same reading code path the env source is).
fn write_client_secret(directory: &Path, value: &str) -> PathBuf {
    let path = directory.join("client-secret.txt");
    std::fs::write(&path, format!("{value}\n")).expect("a client secret file");
    path
}

#[test]
fn oauth_settings_that_cannot_authorize_the_server_are_refused() {
    let directory = scratch("oauth-validation");
    let credentials = directory.join("credentials.json");

    // OAuth on a child-process server — mirrors the bearer-token refusal.
    let mut child = oauth_server(
        "childoauth",
        "http://127.0.0.1:1/mcp".to_string(),
        authorization_code_oauth(credentials.clone()),
    );
    child.command = Some("some-program".to_string());
    child.url = None;
    let error = format!("{:#}", child.transport().unwrap_err());
    assert!(
        error.contains("childoauth") && error.contains("child process") && error.contains("oauth"),
        "a child process with oauth settings is refused, naming the server: {error}"
    );

    // A bearer token together with oauth settings: one way to authorize.
    let mut bearer = oauth_server(
        "bothways",
        "http://127.0.0.1:1/mcp".to_string(),
        authorization_code_oauth(credentials.clone()),
    );
    bearer.bearer_token_env = Some("SOME_TOKEN".to_string());
    let error = format!("{:#}", bearer.transport().unwrap_err());
    assert!(
        error.contains("bothways") && error.contains("bearer token") && error.contains("oauth"),
        "bearer plus oauth is refused: {error}"
    );

    // authorization_code without a credentials_file has nowhere to refresh from.
    let mut no_file = authorization_code_oauth(credentials.clone());
    no_file.credentials_file = None;
    let server = oauth_server("nowhere", "http://127.0.0.1:1/mcp".to_string(), no_file);
    let error = format!("{:#}", server.transport().unwrap_err());
    assert!(
        error.contains("nowhere") && error.contains("credentials_file"),
        "authorization_code names its missing store: {error}"
    );

    // client_credentials without a secret source can never exchange.
    let no_secret = McpOAuthConfig {
        grant: OAuthGrant::ClientCredentials,
        client_id: Some("some-client".to_string()),
        client_secret_env: None,
        client_secret_file: None,
        credentials_file: None,
        redirect_uri: None,
        scopes: Vec::new(),
    };
    let server = oauth_server("nosecret", "http://127.0.0.1:1/mcp".to_string(), no_secret);
    let error = format!("{:#}", server.transport().unwrap_err());
    assert!(
        error.contains("nosecret") && error.contains("client_secret_env"),
        "client_credentials names its missing secret source: {error}"
    );
}

#[tokio::test]
async fn an_authorization_code_server_refreshes_its_stored_token() {
    let directory = scratch("oauth-refresh");
    let (fake, serving) = start_fake_oauth("Bearer fresh-access").await;
    let credentials_file = directory.join("credentials.json");
    std::fs::write(
        &credentials_file,
        json!({
            "client_id": "test-client",
            "token_response": {
                "access_token": "stale-access",
                "token_type": "Bearer",
                "expires_in": 3600,
                "refresh_token": "stale-refresh",
            },
            "granted_scopes": ["mcp"],
            "token_received_at": 1,
            "issuer": fake.base,
        })
        .to_string(),
    )
    .expect("seeded credentials");
    let mut oauth = authorization_code_oauth(credentials_file.clone());
    oauth.client_id = Some("test-client".to_string());
    oauth.client_secret_file = Some(write_client_secret(&directory, "test-client-secret"));
    let config = oauth_server("remote", format!("{}/mcp", fake.base), oauth);

    let host = Arc::new(McpHost::connect(&[config]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));
    let tools = registry.definitions();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert!(
        names.contains(&"remote__echo"),
        "the refreshed server lists: {names:?}"
    );
    let session = Session::new("/var/tmp");
    let answer = registry
        .call("remote__echo", &json!({"text": "hi"}), &session, None)
        .await
        .expect("a call with the refreshed token");
    assert_eq!(answer, Value::String("echo: hi".to_string()));

    // The token endpoint saw the refresh — with the configured secret, which
    // proves the secretless stored client was re-configured with it (the
    // secret travels in the body or a Basic header, per the advertised
    // auth methods).
    let token_requests = fake.token_requests();
    assert!(
        token_requests
            .iter()
            .any(|(body, _)| body.contains("grant_type=refresh_token")),
        "a refresh_token grant happened: {token_requests:?}"
    );
    let basic = {
        use base64::Engine as _;
        format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("test-client:test-client-secret")
        )
    };
    assert!(
        token_requests.iter().any(|(body, authorization)| {
            body.contains("client_secret=test-client-secret")
                || authorization.as_deref() == Some(basic.as_str())
        }),
        "the refresh carried the configured client secret: {token_requests:?}"
    );
    let authorizations = fake.mcp_authorizations();
    assert!(
        !authorizations.is_empty()
            && authorizations
                .iter()
                .all(|seen| seen == "Bearer fresh-access"),
        "every MCP call carried only the refreshed token: {authorizations:?}"
    );
    let stored = std::fs::read_to_string(&credentials_file).expect("the credentials file");
    assert!(
        stored.contains("fresh-refresh"),
        "the rotated refresh token was persisted: {stored}"
    );
    serving.abort();
}

#[tokio::test]
async fn a_client_credentials_server_renews_its_token_when_rejected() {
    let directory = scratch("oauth-cc");
    let (fake, serving) = start_fake_oauth("Bearer cc-token-2").await;
    let oauth = McpOAuthConfig {
        grant: OAuthGrant::ClientCredentials,
        client_id: Some("cc-client".to_string()),
        client_secret_env: None,
        client_secret_file: Some(write_client_secret(&directory, "cc-secret")),
        credentials_file: None,
        redirect_uri: None,
        scopes: vec!["mcp".to_string()],
    };
    let config = oauth_server("service", format!("{}/mcp", fake.base), oauth);

    let host = Arc::new(McpHost::connect(&[config]).await);
    let registry = Registry::builtin().with_mcp(Arc::clone(&host));
    let tools = registry.definitions();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert!(
        names.contains(&"service__echo"),
        "connect renewed past the first token and listed: {names:?}"
    );
    let session = Session::new("/var/tmp");
    let answer = registry
        .call("service__echo", &json!({"text": "hi"}), &session, None)
        .await
        .expect("a call after renewal, without reconnecting");
    assert_eq!(answer, Value::String("echo: hi".to_string()));

    let grants = fake
        .token_requests()
        .into_iter()
        .filter(|(body, _)| body.contains("grant_type=client_credentials"))
        .count();
    assert_eq!(grants, 2, "the initial exchange plus one renewal");
    let authorizations = fake.mcp_authorizations();
    assert!(
        authorizations
            .iter()
            .any(|seen| seen == "Bearer cc-token-1"),
        "the first token was tried and rejected: {authorizations:?}"
    );
    assert_eq!(
        authorizations.last().map(String::as_str),
        Some("Bearer cc-token-2"),
        "the renewed token is what calls now carry: {authorizations:?}"
    );
    serving.abort();
}

#[tokio::test]
async fn login_exchanges_the_returned_code_and_stores_the_credentials() {
    let directory = scratch("oauth-login");
    let (fake, serving) = start_fake_oauth("Bearer login-access").await;
    // A loopback redirect URI with an explicit port: login listens there.
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a probe listener");
    let port = probe.local_addr().expect("the probe's address").port();
    drop(probe);

    let credentials_file = directory.join("credentials.json");
    let mut oauth = authorization_code_oauth(credentials_file.clone());
    oauth.client_id = Some("test-client".to_string());
    oauth.client_secret_file = Some(write_client_secret(&directory, "login-secret"));
    oauth.redirect_uri = Some(format!("http://127.0.0.1:{port}/callback"));
    let config = oauth_server("remote", format!("{}/mcp", fake.base), oauth);

    let session = begin_login(&config).await.expect("a login session");
    assert!(
        session.redirect_uri.contains(&port.to_string()),
        "the configured loopback redirect is used: {}",
        session.redirect_uri
    );
    let state = form_value(
        session.auth_url.split('?').nth(1).unwrap_or_default(),
        "state",
    )
    .expect("the authorization URL carries a state");
    finish_login(
        session,
        &format!("http://127.0.0.1:{port}/callback?code=test-code&state={state}"),
    )
    .await
    .expect("the login finishes");

    let token_requests = fake.token_requests();
    assert!(
        token_requests.iter().any(|(body, _)| {
            body.contains("grant_type=authorization_code") && body.contains("code=test-code")
        }),
        "the returned code was exchanged: {token_requests:?}"
    );
    assert!(
        token_requests
            .iter()
            .any(|(body, _)| body.contains("code_verifier=")),
        "the exchange carried the PKCE verifier: {token_requests:?}"
    );
    let stored: Value = serde_json::from_str(
        &std::fs::read_to_string(&credentials_file).expect("the credentials file"),
    )
    .expect("stored credentials parse");
    assert_eq!(
        stored.pointer("/token_response/access_token"),
        Some(&json!("login-access")),
        "the issued token is stored: {stored}"
    );
    serving.abort();
}
