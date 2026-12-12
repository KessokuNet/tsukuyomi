//! The bridge, end to end, with no bot and no network: a fake web channel that serves the
//! routes the web channel documents, and a real ACP client on the other end of an in-memory
//! connection.
//!
//! What these tests prove is the mapping, not the shape of any one message: a prompt that
//! arrives as ACP becomes a message in the room the session derives, and the turn that
//! follows comes back as `session/update`s, in order, ending with a `session/prompt`
//! response. The bot itself is a script of frames, which is the point: nothing here can
//! pass by asking a model anything.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use agent_client_protocol::v1::schema as acp;
use agent_client_protocol::{Channel, Client};
use stable_eyre::Result;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;

use crate::pots::Pots;
use crate::server::{Server, ServerConfig};
use crate::sessions::WebSessions;

/// A working directory whose last component is a room name the channel takes.
fn scratch(name: &str) -> std::path::PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = format!("taacp-{}-{}-{name}", std::process::id(), NEXT.fetch_add(1, Ordering::SeqCst));
    let path = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&path).expect("a scratch directory");
    path
}

/// The room a directory becomes, as the bridge derives it.
fn room_of(cwd: &std::path::Path) -> String {
    crate::sessions::room_for(crate::sessions::DEFAULT_PREFIX, cwd)
}

// ---------------------------------------------------------------------------------------
// The fake web channel
// ---------------------------------------------------------------------------------------

/// What the fake channel holds: the rooms, their messages, and the frames a reader gets.
struct State {
    messages: StdMutex<Vec<Value>>,
    frames: broadcast::Sender<(u64, Value)>,
    next_id: AtomicU64,
    /// How many streams are open now: the script waits for one instead of publishing into
    /// a broadcast nobody is listening to.
    watching: AtomicUsize,
    places: StdMutex<Vec<String>>,
    posts: StdMutex<Vec<String>>,
    /// What the "bot" does after each prompt.
    script: StdMutex<Vec<Value>>,
}

impl State {
    fn publish(&self, frame: Value) {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        // A send with no receiver is a frame nobody was there for, which is what an empty
        // room is; the script waits for a watcher before it starts.
        let _ = self.frames.send((id, frame));
    }
}

/// A fake web channel on a loopback port.
struct Fake {
    base: String,
    state: Arc<State>,
    task: tokio::task::JoinHandle<()>,
}

impl Fake {
    async fn start(script: Vec<Value>, messages: Vec<Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("the port's address");
        let (frames, _) = broadcast::channel(128);
        let state = Arc::new(State {
            messages: StdMutex::new(messages),
            frames,
            next_id: AtomicU64::new(1),
            watching: AtomicUsize::new(0),
            places: StdMutex::new(Vec::new()),
            posts: StdMutex::new(Vec::new()),
            script: StdMutex::new(script),
        });
        let served = state.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(handle(socket, served.clone()));
            }
        });
        Self {
            base: format!("http://{address}"),
            state,
            task,
        }
    }

    fn pots(&self) -> Pots {
        Pots::new(self.base.clone(), None).expect("a client")
    }

    fn posted(&self) -> Vec<String> {
        self.state.posts.lock().unwrap().clone()
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle(mut socket: TcpStream, state: Arc<State>) {
    let Some(request) = read_request(&mut socket).await else {
        return;
    };
    let path = request.path.split('?').next().unwrap_or(&request.path).to_string();
    let query = request.path.split_once('?').map(|(_, query)| query.to_string());

    if request.method == "GET" && path == "/api/health" {
        return json_answer(&mut socket, json!({"ok": true, "channel": "web", "places": state.places.lock().unwrap().len(), "watching": true})).await;
    }
    if request.method == "GET" && path == "/api/me" {
        return json_answer(&mut socket, json!({"channel": "web", "user": "cappy", "person": "web:@cappy", "bot": "kaguya", "auth": "none"})).await;
    }
    if request.method == "GET" && path == "/api/places" {
        let places: Vec<Value> = state
            .places
            .lock()
            .unwrap()
            .iter()
            .map(|name| json!({"place": format!("web:#{name}"), "name": name, "kind": "dm"}))
            .collect();
        return json_answer(&mut socket, json!({ "places": places })).await;
    }
    if request.method == "POST" && path == "/api/places" {
        let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
        let name = body["name"].as_str().unwrap_or_default().to_string();
        state.places.lock().unwrap().push(name.clone());
        return json_answer(&mut socket, json!({"place": {"place": format!("web:#{name}"), "name": name, "kind": "dm"}})).await;
    }
    if let Some(rest) = path.strip_prefix("/api/places/") {
        let (room, action) = rest.split_once('/').unwrap_or((rest, ""));
        if action == "messages" && request.method == "GET" {
            let limit = query
                .as_deref()
                .and_then(|query| query.split('=').nth(1))
                .and_then(|limit| limit.parse::<usize>().ok())
                .unwrap_or(50);
            let messages = state.messages.lock().unwrap().clone();
            let tail: Vec<Value> = messages
                .into_iter()
                .rev()
                .take(limit)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            return json_answer(
                &mut socket,
                json!({"place": {"place": format!("web:#{room}"), "name": room, "kind": "dm"}, "messages": tail}),
            )
            .await;
        }
        if action == "messages" && request.method == "POST" {
            let body: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
            let text = body["text"].as_str().unwrap_or_default().to_string();
            state.posts.lock().unwrap().push(text.clone());
            let at = 1_700_000_000_000u64;
            state.messages.lock().unwrap().push(json!({
                "address": format!("web:#{room}/m-1"),
                "place": format!("web:#{room}"),
                "person": "web:@cappy",
                "personName": "cappy",
                "fromMe": false,
                "text": text,
                "at": at,
            }));
            // The bot works because a message arrived: the script waits for a reader, then
            // says what the turn did, a frame at a time.
            let script = state.script.lock().unwrap().clone();
            let state = state.clone();
            tokio::spawn(async move {
                while state.watching.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                for frame in script {
                    // A message frame also belongs in the room's stored conversation.
                    if frame["type"] == "message"
                        && let Some(message) = frame.get("message")
                    {
                        state.messages.lock().unwrap().push(message.clone());
                    }
                    state.publish(frame);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
            return json_answer(
                &mut socket,
                json!({"event": "m-1", "place": format!("web:#{room}"), "message": format!("web:#{room}/m-1"), "at": at, "working": false, "steer": false}),
            )
            .await;
        }
        if action == "stream" && request.method == "GET" {
            return stream(&mut socket, room.to_string(), state).await;
        }
    }
    let _ = socket
        .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        .await;
}

/// Serve one room's stream: a hello, then every frame published while the reader is there.
async fn stream(socket: &mut TcpStream, room: String, state: Arc<State>) {
    let head = "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n";
    if socket.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let hello = json!({"type": "hello", "place": format!("web:#{room}"), "working": false, "id": 0, "at": 1});
    let _ = socket
        .write_all(format!("event: hello\ndata: {hello}\n\n").as_bytes())
        .await;
    let mut frames = state.frames.subscribe();
    state.watching.fetch_add(1, Ordering::SeqCst);
    let _guard = Watching(state.clone());
    // A comment, as the real channel sends, so a parser that refuses one is caught here.
    let _ = socket.write_all(b": ping\n\n").await;
    while let Ok((id, frame)) = frames.recv().await {
        let kind = frame["type"].as_str().unwrap_or("turn").to_string();
        let line = format!("id: {id}\nevent: {kind}\ndata: {frame}\n\n");
        if socket.write_all(line.as_bytes()).await.is_err() {
            return;
        }
    }
}

/// Leaves the watcher count when a stream ends, however it ends.
struct Watching(Arc<State>);

impl Drop for Watching {
    fn drop(&mut self) {
        self.0.watching.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}

async fn read_request(socket: &mut TcpStream) -> Option<Request> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = socket.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if boundary(&buffer).is_some() {
            break;
        }
    }
    let end = boundary(&buffer)?;
    let head = String::from_utf8_lossy(&buffer[..end]).to_string();
    let mut lines = head.lines();
    let mut first = lines.next()?.split_whitespace();
    let method = first.next()?.to_string();
    let path = first.next()?.to_string();
    let length = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .next()
        .unwrap_or(0);
    let mut body = buffer[end + 4..].to_vec();
    while body.len() < length {
        let read = socket.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(length);
    Some(Request { method, path, body })
}

fn boundary(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

async fn json_answer(socket: &mut TcpStream, body: Value) {
    let body = body.to_string();
    let _ = socket
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await;
}

// ---------------------------------------------------------------------------------------
// The ACP client side
// ---------------------------------------------------------------------------------------

/// Everything the client was sent, in order.
type Updates = Arc<StdMutex<Vec<acp::SessionNotification>>>;

fn collector() -> Updates {
    Arc::new(StdMutex::new(Vec::new()))
}

/// What a client needs to open one session against `server` and speak to it.
async fn with_client<F>(server: Server, updates: Updates, body: F) -> Result<()>
where
    F: AsyncFnOnce(
        agent_client_protocol::v1::ConnectionTo<agent_client_protocol::Agent>,
        Updates,
    ) -> Result<()>,
{
    let (agent, client) = Channel::duplex();
    let running = tokio::spawn(async move {
        // The far end ends when the client's half closes, which is after the body returns.
        let _ = server.serve(agent).await;
    });
    let collected = updates.clone();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        Client
            .v1()
            .name("tsukuyomi-acp-tests")
            .on_receive_notification(
                async move |notification: acp::SessionNotification, _cx| {
                    updates.lock().unwrap().push(notification);
                    Ok(())
                },
                agent_client_protocol::on_receive_notification!(),
            )
            .connect_with(client, async |cx| {
                body(cx, collected)
                    .await
                    .map_err(|error| agent_client_protocol::Error::internal_error().data(error.to_string()))
            }),
    )
    .await;
    running.abort();
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => stable_eyre::eyre::bail!("the client ended with {error}"),
        Err(_) => stable_eyre::eyre::bail!("the connection did not finish in 20 seconds (a hang)"),
    }
}

/// A server over a fake channel, with the given working directory as its place.
fn server(fake: &Fake) -> Server {
    Server::new(
        Arc::new(WebSessions::new(fake.pots())),
        ServerConfig {
            turn_timeout: Duration::from_secs(15),
            ..ServerConfig::default()
        },
    )
}

/// The names of the updates a client was sent, in order.
fn kinds(updates: &Updates) -> Vec<&'static str> {
    updates
        .lock()
        .unwrap()
        .iter()
        .map(|notification| match &notification.update {
            acp::SessionUpdate::AgentMessageChunk(_) => "agent_message_chunk",
            acp::SessionUpdate::AgentThoughtChunk(_) => "agent_thought_chunk",
            acp::SessionUpdate::UserMessageChunk(_) => "user_message_chunk",
            acp::SessionUpdate::ToolCall(_) => "tool_call",
            acp::SessionUpdate::ToolCallUpdate(_) => "tool_call_update",
            _ => "other",
        })
        .collect()
}

/// The frames a stub bot publishes for one prompt: a thought, streamed text, a tool call
/// and its result, the message it sends, and the end of the turn.
fn stub_turn(room: &str) -> Vec<Value> {
    vec![
        json!({"type": "turn", "kind": "start", "event": {"model": "stub", "inputs": ["run the tests"]}}),
        json!({"type": "turn", "kind": "think", "event": {"text": "The tests are where I look first."}}),
        json!({"type": "turn", "kind": "text", "event": {"text": "Let me look at "}}),
        json!({"type": "turn", "kind": "text", "event": {"text": "the tests."}}),
        json!({"type": "turn", "kind": "tool", "event": {"name": "bash", "arguments": "{\"command\":\"cargo test\"}"}}),
        json!({"type": "turn", "kind": "result", "event": {"name": "bash", "exit": "ok", "ms": 1200, "bytes": 27, "output": "test result: ok. 3 passed"}}),
        json!({"type": "message", "message": {
            "address": format!("web:#{room}/m-2"),
            "place": format!("web:#{room}"),
            "person": "web:@kaguya-bot",
            "personName": "kaguya",
            "fromMe": true,
            "text": "Let me look at the tests.\n\nAll green.",
            "at": 1_700_000_000_100u64,
        }}),
        json!({"type": "turn", "kind": "send", "event": {"to": format!("web:#{room}"), "address": format!("web:#{room}/m-2"), "chars": 34}}),
        json!({"type": "turn", "kind": "end", "event": {"rounds": 2, "tools": 1, "sends": 1}}),
    ]
}

// ---------------------------------------------------------------------------------------
// The tests
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn a_prompt_is_a_pots_message_and_the_turn_comes_back_as_updates() -> Result<()> {
    let cwd = scratch("prompt");
    let room = room_of(&cwd);
    let fake = Fake::start(stub_turn(&room), Vec::new()).await;
    let updates = collector();
    let server = server(&fake);

    let expected = format!("pots:web:#{room}");
    with_client(server, updates.clone(), async move |cx, _| {
        let initialize = cx
            .send_request(acp::InitializeRequest::new(
                agent_client_protocol::schema::ProtocolVersion::V1,
            ))
            .block_task()
            .await?;
        assert!(
            initialize.agent_capabilities.load_session,
            "a client that stores a session id must be able to come back to it"
        );

        let new = cx
            .send_request(acp::NewSessionRequest::new(&cwd))
            .block_task()
            .await?;
        // The mapping, as the client sees it: the id names the place the room is.
        assert_eq!(new.session_id.0.as_ref(), expected.as_str());

        let response = cx
            .send_request(acp::PromptRequest::new(
                new.session_id.clone(),
                vec![acp::ContentBlock::Text(acp::TextContent::new("run the tests"))],
            ))
            .block_task()
            .await?;
        assert_eq!(response.stop_reason, acp::StopReason::EndTurn);
        Ok(())
    })
    .await?;

    assert_eq!(
        fake.posted(),
        vec!["run the tests".to_string()],
        "the prompt reached pots as one message"
    );
    assert_eq!(
        *fake.state.places.lock().unwrap(),
        vec![room.clone()],
        "the session's room was made on the pots side before the prompt"
    );
    assert_eq!(
        kinds(&updates),
        vec![
            "agent_thought_chunk",
            "agent_message_chunk",
            "agent_message_chunk",
            "tool_call",
            "tool_call_update",
            "agent_message_chunk",
        ],
        "the turn's frames, in the order the bot did them"
    );

    let updates = updates.lock().unwrap();
    match &updates[3].update {
        acp::SessionUpdate::ToolCall(call) => {
            assert_eq!(call.name.as_deref(), Some("bash"));
            assert_eq!(call.title, "bash: cargo test");
            assert_eq!(call.kind, acp::ToolKind::Execute);
            assert_eq!(call.status, acp::ToolCallStatus::InProgress);
            assert_eq!(call.raw_input.as_ref().unwrap()["command"], "cargo test");
        }
        other => panic!("the tool call was sent as {other:?}"),
    }
    match &updates[4].update {
        acp::SessionUpdate::ToolCallUpdate(update) => {
            assert_eq!(update.fields.status, Some(acp::ToolCallStatus::Completed));
            assert_eq!(update.fields.content.as_ref().unwrap().len(), 1);
        }
        other => panic!("the tool result was sent as {other:?}"),
    }
    if let acp::SessionUpdate::AgentMessageChunk(chunk) = &updates[5].update
        && let acp::ContentBlock::Text(text) = &chunk.content
    {
        assert_eq!(text.text, "Let me look at the tests.\n\nAll green.");
    } else {
        panic!("the bot's message was not the last thing sent");
    }
    Ok(())
}

#[tokio::test]
async fn loading_a_session_replays_its_conversation_from_pots() -> Result<()> {
    let cwd = scratch("load");
    let room = room_of(&cwd);
    // A conversation the bot had before this bridge was ever started.
    let history = vec![
        json!({"address": format!("web:#{room}/m-1"), "place": format!("web:#{room}"), "person": "web:@cappy", "personName": "cappy", "fromMe": false, "text": "hello", "at": 1}),
        json!({"address": format!("web:#{room}/m-2"), "place": format!("web:#{room}"), "person": "web:@bot", "personName": "kaguya", "fromMe": true, "text": "hi there", "at": 2}),
    ];
    let fake = Fake::start(Vec::new(), history).await;
    let updates = collector();
    let server = server(&fake);

    let id = format!("pots:web:#{room}");
    let wanted = id.clone();
    with_client(server, updates.clone(), async move |cx, _| {
        cx.send_request(acp::InitializeRequest::new(
            agent_client_protocol::schema::ProtocolVersion::V1,
        ))
        .block_task()
        .await?;
        let loaded = cx
            .send_request(acp::LoadSessionRequest::new(
                acp::SessionId::new(wanted.clone()),
                &cwd,
            ))
            .block_task()
            .await?;
        let _ = loaded;
        Ok(())
    })
    .await?;

    assert_eq!(
        kinds(&updates),
        vec!["user_message_chunk", "agent_message_chunk"],
        "the conversation was replayed as the messages it was, the user's first"
    );
    assert_eq!(*fake.state.places.lock().unwrap(), vec![room]);
    Ok(())
}

#[tokio::test]
async fn a_prompt_for_a_session_nobody_opened_is_an_error_not_a_guess() -> Result<()> {
    let fake = Fake::start(Vec::new(), Vec::new()).await;
    let updates = collector();
    let server = server(&fake);
    with_client(server, updates, async move |cx, _| {
        cx.send_request(acp::InitializeRequest::new(
            agent_client_protocol::schema::ProtocolVersion::V1,
        ))
        .block_task()
        .await?;
        let answer = cx
            .send_request(acp::PromptRequest::new(
                acp::SessionId::new("pots:web:#never-opened"),
                vec![acp::ContentBlock::Text(acp::TextContent::new("hello"))],
            ))
            .block_task()
            .await;
        let error = answer.expect_err("a session nobody opened cannot be prompted");
        assert!(
            error.to_string().contains("never-opened") || format!("{error:?}").contains("never-opened"),
            "the error names the session: {error}"
        );
        Ok(())
    })
    .await
}
