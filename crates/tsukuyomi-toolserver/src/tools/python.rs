//! `python_codemode`: structured Python in pooled subprocess workers, with tools it can call.
//!
//! The model gives one `code` string and optional JSON `arguments`. Python runs in a
//! subprocess on *this* host — the toolserver's namespace, not the harness's — with
//! full builtins and the session's working directory: a script *can* import `os` or
//! read files directly. The intended way out is `tools.<name>(args)`, which the runner
//! answers by calling the registry's own tools over structured frames, with
//! `tools.help()` listing what that is; a script that bypasses it is spending the
//! toolserver's own authority, which is what the Containment section below is about.
//! The point of the tool is structured code in, structured results out: models stop
//! shelling out to `python3 - <<EOF` heredocs through `bash`, where quoting is fragile
//! and a wedged script hangs silently.
//!
//! The protocol is newline-delimited JSON on a worker's stdin and stdout. Workers are
//! long-lived and reused: spawning an interpreter per call would inflate PIDs and pay
//! startup on every script, so a bounded pool (see `Pool`, at most four) holds a few of
//! them, each driven by its own Tokio task.
//!
//! * run (to a worker): `{"id":1,"code":"…","arguments":…,"help":[…]}`
//! * request (from Python): `{"id":1,"name":"read","arguments":{…}}`
//! * response (to Python): `{"id":1,"ok":true,"result":<any JSON>}` or
//!   `{"id":1,"ok":false,"error":"…"}`
//! * log (from Python): `{"log":"…"}`
//! * final (from Python): `{"result":<any JSON>,"id":1}` — the tool call's answer
//!
//! Python sees `args` (the call's arguments) and `tools.help()` (the advertised
//! definitions, so a script can look up what it may call). Everything is bounded:
//! code size, argument size, per-frame size, log size, result size, number of tool
//! calls and wall-clock time. A script that exceeds any bound is killed and the
//! error says which bound.
//!
//! # Why a subprocess, and not PyO3
//!
//! Both would use the system Python. They differ in where it runs.
//!
//! * **Embedded (PyO3, linked to the system libpython).** No interpreter startup,
//!   and the binding ergonomics are the best of the two. Against that: the
//!   toolserver binary is linked against one libpython version, so its build needs
//!   that version's headers (this host has the library and no `python3-config` or
//!   `Python.h` at all); a stuck script holds the GIL and there is no way to kill
//!   it from outside — the timeout would have to hope the interpreter checks it;
//!   and a crash or abort in model-written code takes the toolserver, and every
//!   other call on the connection, down with it. An embedded interpreter is not a
//!   sandbox, and the exposure here is scripts a model wrote.
//! * **Subprocess (this tool).** Workers are pooled and long-lived, so startup is
//!   paid once per worker rather than once per call, in exchange for the
//!   properties that matter for untrusted code: the script is its own process,
//!   killed when its deadline is up, and its worst failure is one failed call.
//!   It also needs nothing at build time beyond a `python3` on the host at run
//!   time.
//!
//! # Containment belongs to the toolhost, not to codemode
//!
//! These workers are **unconfined**: codemode creates no scope, container or
//! namespace of its own. Any containment is the toolserver deployment's — the
//! systemd unit, OCI container, coder sandbox or microVM that runs
//! `tsukuyomi-toolserver` is the trust boundary, and a script inherits that
//! boundary with the toolserver's own authority. That is deliberate: codemode
//! confining itself (transient units over D-Bus, a nested sandbox container)
//! duplicates the deployment's job and couples the tool to one host shape.
//! What codemode enforces itself is resource hygiene, not a security boundary:
//! pool size, per-call frame/code/result bounds, tool-call counts and deadlines.
//! Do not deploy the toolserver somewhere its user could not already run the
//! same scripts through `bash`.
//!
//! The subprocess is chosen for the second column. If a future host's Python is
//! embedded for latency, the protocol below — frames in, frames out — is the
//! seam that would change and nothing above it.

use std::collections::VecDeque;
use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex as TokioMutex, mpsc};
use tsukuyomi_core::ToolDef;

use super::{Args, EventSender, Registry, RunFuture, Session, Tool, ToolError, schema};

/// Most characters of source a call carries.
const MAX_CODE_CHARS: usize = 32_000;
/// Most bytes of one protocol frame, in either direction.
const MAX_FRAME_BYTES: usize = 256 * 1024;
/// Most tool calls one script may make.
const MAX_CALLS: usize = 32;
/// Most log lines kept, and characters per line.
const MAX_LOGS: usize = 32;
const MAX_LOG_CHARS: usize = 1_000;
/// Most characters of the result the model is handed.
const MAX_RESULT_CHARS: usize = 32_000;
/// Default wall-clock limit for one script, in seconds.
const DEFAULT_TIMEOUT_SECONDS: f64 = 30.0;
/// The longest timeout a call may ask for, in seconds.
const MAX_TIMEOUT_SECONDS: f64 = 300.0;

/// The runner Python sees: stdin/stdout are the protocol, stderr is dropped.
///
/// A worker is one process looping over run requests, so the interpreter is paid
/// for once and reused. Each run executes the model's source in a fresh
/// namespace (the worker's globals are reset per run), and a `return` in the
/// source is the call's answer.
const RUNNER: &str = r#"
import sys, json, io

sys.stdout.reconfigure(line_buffering=True)
sys.stdin.reconfigure(line_buffering=True)
_protocol = sys.stdout

def _send(obj):
    _protocol.write(json.dumps(obj) + "\n")
    _protocol.flush()

def _read():
    line = sys.stdin.readline()
    if not line:
        return None
    return json.loads(line)

_next = [0]

def _call_tool(name, arguments=None):
    _next[0] += 1
    _send({"id": _next[0], "name": name,
           "arguments": {} if arguments is None else arguments})
    reply = _read()
    if reply is None:
        raise RuntimeError("the tool host went away")
    if reply.get("ok"):
        return reply.get("result")
    raise RuntimeError(reply.get("error"))

class _Namespace:
    # One MCP server's tools, reached as tools.<server>.<tool>(...): the
    # dotted spelling codemode scripts are trained to write. Attribute
    # access here sends the full dotted name; the flattened spelling
    # (tools.<server>_<tool>) is resolved by the registry, in the one
    # place that knows the real names.
    def __init__(self, prefix):
        self._prefix = prefix
    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        full = self._prefix + "__" + name
        def call(arguments=None):
            return _call_tool(full, arguments)
        return call

class _Tools:
    def __init__(self, help_entries):
        self._help = help_entries
    def help(self):
        return self._help
    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        names = [entry.get("name") for entry in self._help
                 if isinstance(entry, dict)]
        # A name that is itself a tool stays a flat call (tools.read);
        # any other name a help entry starts with is a server namespace
        # (tools.frankfurter.list_currencies).
        if name not in names and any(
                isinstance(known, str) and known.startswith(name + "__")
                for known in names):
            return _Namespace(name)
        def call(arguments=None):
            return _call_tool(name, arguments)
        return call

def _run_one(request):
    tools = _Tools(request.get("help") or [])
    def log(message):
        _send({"log": str(message)[:1000]})
    namespace = {"tools": tools, "log": log, "args": request.get("arguments"),
                 "__builtins__": __builtins__}
    body = request.get("code") or ""
    # The script's own print() must not reach the protocol stdout: capture
    # it per run and hand it back as log frames. _send bypasses sys.stdout
    # (it writes the saved protocol handle), so tools.* frames still
    # reach the host while capture is installed.
    capture = io.StringIO()
    try:
        code = compile("def _main():\n" + "\n".join(
            ("    " + line) if line.strip() else line for line in body.splitlines()) + "\n", "<python_codemode>", "exec")
        exec(code, namespace)
        sys.stdout = capture
        value = namespace["_main"]()
    except Exception as error:
        sys.stdout = _protocol
        for line in capture.getvalue().splitlines():
            _send({"log": line[:1000]})
        _send({"id": request.get("id"), "error": str(error)})
    else:
        sys.stdout = _protocol
        for line in capture.getvalue().splitlines():
            _send({"log": line[:1000]})
        _send({"id": request.get("id"), "result": value})

while True:
    request = _read()
    if request is None:
        break
    _run_one(request)
"#;

fn definition() -> ToolDef {
    ToolDef::new(
        "python_codemode",
        "Run Python that calls the other tools as functions: `tools.name(args)`, and `tools.help()` \
         lists them. `args` is the optional JSON you pass; return a value to answer the call. \
         The script runs on this host with the session's working directory, like `bash`.",
        schema(
            json!({
                "code": {"type": "string", "description": "the Python source"},
                "arguments": {"description": "any JSON, seen by the script as `args`"},
                "timeout": {"type": "number", "description": "seconds (default 30, max 300)"},
            }),
            &["code"],
        ),
    )
}

/// Most workers the pool keeps, and therefore the most Python processes this host
/// runs for scripts at once.
const MAX_WORKERS: usize = 4;

/// The pool of Python workers, created once per process.
///
/// Workers are long-lived (`/usr/bin/python3` reading run requests off stdin) and
/// reused across calls, so a call's cost is the script, not an interpreter
/// startup; a fresh process per call would inflate PIDs and pay that startup
/// every time. Every worker is driven by its own Tokio task over
/// `tokio::process`; a worker that dies, hangs past its deadline or breaks the
/// protocol is killed and replaced, never taking the toolserver down.
struct Pool {
    idle: VecDeque<Worker>,
    live: usize,
}

struct Worker {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::UnboundedReceiver<String>,
    /// The runtime that spawned this worker. A pooled worker is only usable
    /// inside that runtime: its stdin is bound to it, and another runtime
    /// (a test's, say) cannot write to it. `acquire` treats a mismatch as a
    /// dead worker and replaces it.
    runtime: tokio::runtime::Handle,
}

static POOL: OnceLock<TokioMutex<Pool>> = OnceLock::new();

fn pool() -> &'static TokioMutex<Pool> {
    POOL.get_or_init(|| {
        TokioMutex::new(Pool {
            idle: VecDeque::new(),
            live: 0,
        })
    })
}

/// Run one script on a pooled worker. The toolserver's own registry answers the
/// calls it makes, so the sandbox reaches exactly what the model could reach
/// directly — no more.
pub(crate) async fn run(
    registry: &Registry,
    session: &Session,
    arguments: &Value,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let code = args.text("code")?;
    if code.chars().count() > MAX_CODE_CHARS {
        return Err(ToolError::protocol(format!(
            "code is {} characters; the most a script carries is {MAX_CODE_CHARS}",
            code.chars().count()
        )));
    }
    let given = arguments.get("arguments").cloned().unwrap_or(Value::Null);
    let timeout = args
        .optional_number("timeout")?
        .unwrap_or(DEFAULT_TIMEOUT_SECONDS);
    if !timeout.is_finite() || timeout <= 0.0 || timeout > MAX_TIMEOUT_SECONDS {
        return Err(ToolError::protocol(format!(
            "timeout must be a finite number of seconds up to {MAX_TIMEOUT_SECONDS}"
        )));
    }
    let help: Vec<Value> = registry
        .definitions()
        .iter()
        .map(|definition| {
            json!({
                "name": definition.name,
                "description": definition.description,
                "parameters": definition.parameters,
            })
        })
        .collect();
    let mut worker = acquire(session).await?;
    let outcome = drive(
        &mut worker,
        registry,
        session,
        code,
        given,
        help,
        Duration::from_secs_f64(timeout),
    )
    .await;
    match &outcome {
        Ok(_) => release(worker).await,
        Err(_) => retire(worker).await,
    }
    outcome
}

/// Take a worker from the pool, starting one if there is room.
async fn acquire(session: &Session) -> Result<Worker, ToolError> {
    let shared = pool();
    let mut guard = shared.lock().await;
    let here = tokio::runtime::Handle::current();
    while let Some(mut worker) = guard.idle.pop_front() {
        // A worker from another runtime cannot be written to from this one, and
        // a dead one cannot be used at all; both are replaced, not reused.
        if worker.runtime.id() == here.id() && worker.child.try_wait().ok().flatten().is_none() {
            return Ok(worker);
        }
        guard.live = guard.live.saturating_sub(1);
        let _ = worker.child.kill().await;
        let _ = worker.child.wait().await;
    }
    if guard.live >= MAX_WORKERS {
        return Err(ToolError::execution(
            "python_codemode",
            format!("all {MAX_WORKERS} Python workers are busy"),
        ));
    }
    drop(guard);
    let worker = start_worker(session).await?;
    pool().lock().await.live += 1;
    Ok(worker)
}

/// Return a worker to the pool for the next script.
async fn release(worker: Worker) {
    let mut guard = pool().lock().await;
    guard.idle.push_back(worker);
}

/// Kill a worker and forget it; the next acquire starts a replacement.
async fn retire(mut worker: Worker) {
    let _ = worker.child.kill().await;
    let _ = worker.child.wait().await;
    let mut guard = pool().lock().await;
    guard.live = guard.live.saturating_sub(1);
}

/// Drive one script on one worker: send the run request, answer its tool calls,
/// collect its logs and result, all under the call's deadline.
async fn drive(
    worker: &mut Worker,
    registry: &Registry,
    session: &Session,
    code: &str,
    args: Value,
    help: Vec<Value>,
    timeout: Duration,
) -> Result<Value, ToolError> {
    let request = json!({"id": 1, "code": code, "arguments": args, "help": help});
    let request_bytes = format!("{request}\n").into_bytes();
    if request_bytes.len() > MAX_FRAME_BYTES {
        return Err(ToolError::execution(
            "python_codemode",
            format!(
                "the run request is {} bytes; the most allowed is {MAX_FRAME_BYTES}",
                request_bytes.len()
            ),
        ));
    }
    worker
        .stdin
        .write_all(&request_bytes)
        .await
        .map_err(|error| execution("writing the run request to Python", error))?;
    worker
        .stdin
        .flush()
        .await
        .map_err(|error| execution("flushing the run request to Python", error))?;
    let mut logs: Vec<String> = Vec::new();
    let mut calls = 0usize;
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let received = tokio::time::timeout(remaining, worker.lines.recv()).await;
        let line = match received {
            Ok(Some(line)) => line,
            Ok(None) => {
                return Err(ToolError::execution(
                    "python_codemode",
                    "Python ended without a result".to_string(),
                ));
            }
            Err(_) => {
                return Err(ToolError::execution(
                    "timeout",
                    format!(
                        "the script ran past {} seconds and was killed",
                        timeout.as_secs_f64()
                    ),
                ));
            }
        };
        if line.len() > MAX_FRAME_BYTES {
            return Err(ToolError::execution(
                "python_codemode",
                format!(
                    "Python sent a frame of {} bytes; the most allowed is {MAX_FRAME_BYTES}",
                    line.len()
                ),
            ));
        }
        let frame: Value = serde_json::from_str(&line).map_err(|error| {
            ToolError::execution(
                "python_codemode",
                format!("Python sent unparseable output: {error}"),
            )
        })?;
        if let Some(message) = frame.get("log").and_then(Value::as_str) {
            if logs.len() < MAX_LOGS {
                logs.push(message.chars().take(MAX_LOG_CHARS).collect());
            }
            continue;
        }
        if frame.get("name").is_some() {
            calls += 1;
            if calls > MAX_CALLS {
                return Err(ToolError::execution(
                    "python_codemode",
                    format!("the script made more than {MAX_CALLS} tool calls"),
                ));
            }
            let id = frame.get("id").cloned().unwrap_or(Value::Null);
            let name = frame["name"].as_str().unwrap_or_default().to_string();
            let call_args = frame.get("arguments").cloned().unwrap_or(Value::Null);
            let reply = if name == "python_codemode" {
                json!({"id": id, "ok": false, "error": "python_codemode cannot call itself"})
            } else {
                match registry.call(&name, &call_args, session, None).await {
                    Ok(result) => json!({"id": id, "ok": true, "result": result}),
                    Err(error) => json!({"id": id, "ok": false, "error": error.message}),
                }
            };
            let reply_bytes = format!("{reply}\n").into_bytes();
            if reply_bytes.len() > MAX_FRAME_BYTES {
                return Err(ToolError::execution(
                    "python_codemode",
                    format!(
                        "a tool answer is {} bytes; the most allowed is {MAX_FRAME_BYTES}",
                        reply_bytes.len()
                    ),
                ));
            }
            worker
                .stdin
                .write_all(&reply_bytes)
                .await
                .map_err(|error| execution("answering Python's tool call", error))?;
            worker
                .stdin
                .flush()
                .await
                .map_err(|error| execution("flushing Python's tool answer", error))?;
            continue;
        }
        if let Some(error) = frame.get("error").and_then(Value::as_str) {
            return Err(ToolError::execution("python_codemode", error.to_string()));
        }
        if let Some(result) = frame.get("result") {
            let text = match result {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            };
            if text.chars().count() > MAX_RESULT_CHARS {
                return Err(ToolError::execution(
                    "python_codemode",
                    format!("the script's result is over {MAX_RESULT_CHARS} characters"),
                ));
            }
            let mut body = text;
            if !logs.is_empty() {
                body.push_str("\n\n[log]\n");
                body.push_str(&logs.join("\n"));
            }
            return Ok(Value::String(body));
        }
        return Err(ToolError::execution(
            "python_codemode",
            "Python sent a frame this host does not understand".to_string(),
        ));
    }
}

fn execution(what: &str, error: std::io::Error) -> ToolError {
    ToolError::execution("io", format!("{what}: {error}"))
}

/// Read a worker's stdout line by line, handing each line on as it arrives.
///
/// Runs on its own Tokio task, so a worker's frames are never blocked behind
/// another worker's script; the channel closes when the worker's stdout does.
fn forward(stdout: ChildStdout, sender: mpsc::UnboundedSender<String>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
}

/// Start one Python worker in the toolserver's namespace.
///
/// The interpreter is the system `/usr/bin/python3`, run by a Tokio task over
/// `tokio::process`: stdin is the protocol, stderr is dropped, so nothing the
/// script prints can be mistaken for a frame. The runner program itself goes to
/// a file the worker executes once at startup; per-call code travels as JSON
/// frames, never as a shell argument, so quoting cannot break it — that is the
/// failure this tool exists to remove.
async fn start_worker(session: &Session) -> Result<Worker, ToolError> {
    let script = write_script(&format!("{RUNNER}\n"))?;
    let mut command = Command::new("/usr/bin/python3");
    command
        .arg("-I")
        .arg("-u")
        .arg(&script)
        .current_dir(&session.cwd)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|error| {
        ToolError::execution("spawn_error", format!("starting Python: {error}"))
    })?;
    let stdin = child.stdin.take().expect("spawned with a stdin");
    let stdout = child.stdout.take().expect("spawned with a stdout");
    let (tx, rx) = mpsc::unbounded_channel();
    forward(stdout, tx);
    Ok(Worker {
        child,
        stdin,
        lines: rx,
        runtime: tokio::runtime::Handle::current(),
    })
}

/// Write the runner program to a private temp file a worker executes at startup.
fn write_script(program: &str) -> Result<std::path::PathBuf, ToolError> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "tsukuyomi-python-runner-{}-{}.py",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, program).map_err(|error| {
        ToolError::execution("io", format!("writing the Python runner: {error}"))
    })?;
    Ok(path)
}

/// `python_codemode`, as [`Registry`](super::Registry) serves it.
///
/// Stateless: the registry answers a script's tool calls by dispatching them
/// itself (see `Registry::call`), so this entry only advertises the tool. Holding
/// the registry here would make the registry contain itself.
pub(crate) struct PythonCodeMode;

impl Tool for PythonCodeMode {
    fn definition(&self) -> ToolDef {
        definition()
    }

    fn call<'a>(
        &'a self,
        _session: &'a Session,
        _arguments: &'a Value,
        _events: Option<&'a EventSender>,
    ) -> RunFuture<'a> {
        // Reached only if something calls the entry directly instead of through
        // `Registry::call`, which intercepts `python_codemode` and passes itself.
        Box::pin(async {
            Err(ToolError::protocol(
                "python_codemode must be called through the registry",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn session(dir: &std::path::Path) -> Session {
        Session::new(dir.to_path_buf())
    }

    #[tokio::test]
    async fn a_script_can_call_another_tool_and_returns_its_result() {
        let dir = tempfile::tempdir().expect("a scratch directory");
        std::fs::write(dir.path().join("note.txt"), "hello from a file").unwrap();
        let registry = Registry::builtin();
        // First script also reports its own pid, so the second can prove reuse:
        // the same interpreter process answered both, not a respawn. (Asserting
        // on the pool's live count would be racy — other tests share the pool.)
        let value = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "import os; return tools.read({'path': 'note.txt'}) + '|' + str(os.getpid())", "timeout": 10}),
        )
        .await
        .expect("the script runs");
        let text = value.as_str().expect("a string answer");
        assert!(text.contains("hello from a file"), "{text}");
        let pid = text.rsplit('|').next().expect("a pid").to_string();
        let again = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "import os; return args['x'] + 1", "arguments": {"x": 41}, "timeout": 10}),
        )
        .await
        .expect("the second script runs");
        assert_eq!(again.as_str(), Some("42"));
        let third = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "import os; return str(os.getpid())", "timeout": 10}),
        )
        .await
        .expect("the third script runs");
        assert_eq!(
            third.as_str(),
            Some(pid.as_str()),
            "the same worker process answered both"
        );
    }

    #[tokio::test]
    async fn a_script_that_prints_answers_with_its_prints_as_logs() {
        // A script's print() shares stdout with the protocol by default:
        // the runner captures it and returns it as log lines, so the
        // printed text cannot corrupt the result frame (live-instance
        // regression: "Python sent unparseable output" on print()).
        let dir = tempfile::tempdir().expect("a scratch directory");
        let registry = Registry::builtin();
        let value = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "print('hello from python')\nreturn 42", "timeout": 10}),
        )
        .await
        .expect("the script runs");
        let text = value.as_str().expect("a string answer");
        assert!(text.starts_with("42"), "{text}");
        assert!(text.contains("hello from python"), "{text}");
    }

    #[tokio::test]
    async fn a_script_cannot_call_python_codemode_itself() {
        let dir = tempfile::tempdir().expect("a scratch directory");
        let registry = Registry::builtin();
        let value = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "try:\n    tools.python_codemode({'code': 'return 1'})\nexcept RuntimeError as e:\n    return str(e)", "timeout": 10}),
        )
        .await
        .expect("the outer script runs");
        assert_eq!(value.as_str(), Some("python_codemode cannot call itself"));
    }

    #[tokio::test]
    async fn a_script_past_its_timeout_is_killed() {
        let dir = tempfile::tempdir().expect("a scratch directory");
        let registry = Registry::builtin();
        let error = run(
            &registry,
            &session(dir.path()),
            &json!({"code": "import time; time.sleep(30)", "timeout": 1}),
        )
        .await
        .expect_err("the script times out");
        assert!(error.message.contains("killed"), "{}", error.message);
    }

    #[test]
    fn the_python_tool_is_advertised_beside_the_builtins() {
        let names: Vec<String> = Registry::builtin()
            .definitions()
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert!(names.contains(&"python_codemode".to_string()), "{names:?}");
        let other = PathBuf::from("/usr/bin/python3");
        assert!(other.exists(), "the system interpreter the tool runs");
    }
}
