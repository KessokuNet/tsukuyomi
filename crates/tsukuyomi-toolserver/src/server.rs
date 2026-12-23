//! The server: greet a client, then answer its calls until it goes away.
//!
//! # The three transports
//!
//! [`Server::serve_unix`] listens on a unix socket: mode 0600, beside a token file mode
//! 0600 that the greeting must carry, because a socket in a directory only its owner may
//! enter with a token only its owner may read is the whole of the authentication.
//!
//! [`Server::serve_stdio`] serves one client on stdin and stdout, for
//! `ssh <host> tsukuyomi-toolserver --stdio`. Nothing else changes: same frames, same
//! greeting, same calls. There is no token because ssh has already decided who is on the
//! other end — a token here would be a secret on a command line and no more than that.
//!
//! [`Server::serve_websocket`] serves the same wire over TCP, one message per frame. Its
//! authentication is the transport's: TLS requiring a client certificate (mTLS) before a
//! frame is read, because this wire runs the caller's commands.
//!
//! # One connection
//!
//! The `hello` comes first: the protocol must be [`PROTOCOL`], the token (on a socket) the
//! one beside it, and the answer is `welcome` with the host's name, its version, the
//! methods it serves and every tool it has. A client that cannot be greeted is answered
//! with `bye` and disconnected, naming both protocol versions when that is the reason.
//!
//! After that each `call` runs in its own task, so a `bash` that builds something does not
//! hold the `read` behind it, and each call's output arrives as `event` frames before its
//! `result`. `cancel` stops a call: the task is told, the tool future is dropped, and a
//! running child dies with it.
//!
//! # Masking at this wire
//!
//! [`crate::mask`] is applied here, where every answer leaves: a call's streamed `output`
//! events and its `result` value, and a failure's message. This is the choke point the
//! environment surface (`readTextFile`, `exec`, …) and `tool.call` (built-ins, this host's
//! MCP servers, `python_codemode`) share, so no path back to the model carries a secret
//! unmasked. The two binary reads that return base64 bytes to a runtime (`readBinaryFile`,
//! `readHandleBytes`) are the one exemption: they are a transfer, not text for a model,
//! and masking them would corrupt the bytes. [`crate::tools::Registry::call`] masks a
//! second time for callers inside this process; see [`crate::mask`] for the whole account.

use std::collections::HashMap;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tsukuyomi_core::ToolDef;
use tsukuyomi_toolhost::protocol::{Frame, MAX_FRAME_BYTES, PROTOCOL, WireError};
use tsukuyomi_toolhost::wire::{FrameReader, FrameWriter, LineReader, LineWriter, websocket};

use crate::tools::{EventSender, Registry, Session, ToolError};

/// How long the greeting may take before the connection is taken for broken.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The methods this host serves besides the environment surface, as `welcome` lists them.
pub const TOOL_COMMANDS: [&str; 2] = ["tool.list", "tool.call"];

/// Everything `welcome` lists: the tool methods and the environment methods this host
/// serves, so a client that is greeted knows both halves are here.
pub fn commands() -> Vec<String> {
    TOOL_COMMANDS
        .iter()
        .chain(crate::env::METHODS.iter())
        .map(|name| name.to_string())
        .collect()
}

/// How long a cancelled connection's calls have to answer before they are left behind.
const DRAIN: Duration = Duration::from_secs(5);

/// How long a `--stdio` client's calls may still take after it closed its input.
///
/// A client on stdin and stdout closes stdin when it has said everything it has to say and
/// then waits for the answers — `ssh <host> tsukuyomi-toolserver --stdio` behind a pipe does
/// exactly that — so the calls already accepted are finished rather than thrown away. A
/// socket client that hangs up is gone, and its calls are cancelled at once.
const HALF_CLOSE: Duration = Duration::from_secs(60);

/// What the end of a client's input means.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HalfClose {
    /// The client is gone: stop its calls.
    Cancel,
    /// The client stopped writing and is waiting to be answered: finish them.
    Finish,
}

/// One tool server: the name it answers to and the tools it serves.
///
/// Cheap to clone (an `Arc` inside): one clone per connection.
#[derive(Clone)]
pub struct Server {
    shared: Arc<Shared>,
}

struct Shared {
    /// What this host calls itself, swappable by a reload. Read by snapshot: a greeting
    /// clones it under the lock and drops the guard at once.
    host_name: RwLock<String>,
    version: String,
    /// The greeting token, set by `with_token` — including the one `serve_unix`
    /// generates for itself, which may happen after a clone (a reload watcher, say)
    /// already shares this state, so it cannot require a unique `Arc` the way the
    /// other builder settings do.
    token: RwLock<Option<String>>,
    /// The catalog being served, swappable by a reload. A call snapshots the `Arc` it
    /// starts with and runs entirely on it (a `python_codemode` script calling back
    /// through the same registry included), even if a reload swaps mid-call; dropping
    /// the old `McpHost` then cancels its children only once the last in-flight call
    /// lets go of it.
    registry: RwLock<Arc<Registry>>,
    /// This process's secret-named environment, as at startup. Never swapped: it is
    /// what this process is, not what its config file says.
    base_masker: Arc<crate::mask::Masker>,
    /// The known secrets this host's config file contributes: what
    /// [`Server::with_secret_values`] was given at startup, replaced whole by a reload
    /// from the fresh config — a removed MCP server's values drop out with it. Held
    /// only here, never logged: [`crate::mask::Masker`] prints a count, not a value.
    configured_masker: RwLock<Arc<crate::mask::Masker>>,
}

/// Read a lock, recovering the value if a writer panicked while holding it: a poisoned
/// lock here would only mean a reload died mid-swap, and the serving state it guards is
/// complete values, not a structure a panic can leave half-built.
fn lock_read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Write a lock, recovering the value if a writer panicked while holding it; see
/// [`lock_read`].
fn lock_write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Server {
    /// A server with the six built-in tools, answering to `host_name`.
    pub fn new(host_name: impl Into<String>) -> Self {
        Self {
            shared: Arc::new(Shared {
                host_name: RwLock::new(host_name.into()),
                version: env!("CARGO_PKG_VERSION").to_string(),
                token: RwLock::new(None),
                registry: RwLock::new(Arc::new(Registry::builtin())),
                base_masker: Arc::new(crate::mask::Masker::from_env_pairs(
                    std::env::vars_os().map(|(name, value)| {
                        (
                            name.to_string_lossy().into_owned(),
                            value.to_string_lossy().into_owned(),
                        )
                    }),
                )),
                configured_masker: RwLock::new(Arc::new(crate::mask::Masker::new())),
            }),
        }
    }

    /// Serve these tools instead of the built-ins.
    pub fn with_registry(self, registry: Registry) -> Self {
        *lock_write(&self.shared.registry) = Arc::new(registry);
        self
    }

    /// Say this version instead of the crate's own.
    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.shared_mut().version = version.into();
        self
    }

    /// Require this token in the greeting. [`Server::serve_unix`] makes one of its own.
    ///
    /// The token joins this host's known secrets for masking: a command that prints the
    /// token file's contents gets `[secret]`, never the token.
    pub fn with_token(self, token: impl Into<String>) -> Self {
        *lock_write(&self.shared.token) = Some(token.into());
        self
    }

    /// Add known secret values from this host's own configuration — the secret-named
    /// values of the MCP servers' configured `env` in the host's config file, gathered
    /// by the caller with [`crate::mask::values_from_env_pairs`]. They are held for
    /// masking and never logged or sent anywhere.
    pub fn with_secret_values(self, values: impl IntoIterator<Item = String>) -> Self {
        *lock_write(&self.shared.configured_masker) =
            Arc::new(crate::mask::Masker::with_values(values));
        self
    }

    /// What this host calls itself.
    pub fn host_name(&self) -> String {
        lock_read(&self.shared.host_name).clone()
    }

    /// The registry being served right now, as a snapshot a call can run on whole.
    fn registry_snapshot(&self) -> Arc<Registry> {
        Arc::clone(&lock_read(&self.shared.registry))
    }

    /// The masker for this host's own known secrets right now: the process environment
    /// merged with the configured snapshot and, when one is set, the socket token.
    /// Built fresh where needed — a call merges a session's shell environment over it —
    /// and never held across an await: this value is a snapshot, not a guard.
    fn effective_masker(&self) -> Arc<crate::mask::Masker> {
        let configured = Arc::clone(&lock_read(&self.shared.configured_masker));
        let token = lock_read(&self.shared.token).clone();
        let mut masker = self.shared.base_masker.merged(&configured);
        if let Some(token) = token {
            masker = masker.merged(&crate::mask::Masker::with_values([token]));
        }
        Arc::new(masker)
    }

    /// Swap the serving state whole: the registry, the configured secrets (replaced,
    /// not merged — values from removed MCP servers drop out, while the process
    /// environment and the socket token always stay), and the host name when given.
    ///
    /// The swap itself is three lock writes and no await, so a call in flight keeps
    /// running on the snapshot it started with; the next greeting, `tool.list` and call
    /// see the new state.
    pub fn reload(
        &self,
        registry: Registry,
        secret_values: impl IntoIterator<Item = String>,
        host_name: Option<String>,
    ) {
        let configured = crate::mask::Masker::with_values(secret_values);
        let tools = registry.definitions().len();
        *lock_write(&self.shared.registry) = Arc::new(registry);
        *lock_write(&self.shared.configured_masker) = Arc::new(configured);
        if let Some(host_name) = host_name {
            *lock_write(&self.shared.host_name) = host_name;
        }
        tracing::info!(tools, "tool catalog reloaded");
    }

    /// Rebuild the serving state from `config` and swap it in: connect its MCP servers
    /// first (the old registry keeps serving meanwhile — no gap), then [`Self::reload`]
    /// with the config's [`crate::config::Config::configured_secrets`].
    ///
    /// A server that will not connect is left out and the rest still applies, exactly
    /// as at startup (`McpHost::connect` logs and skips it). Returns the new catalog
    /// size, for the caller's log line.
    pub async fn reload_from_config(
        &self,
        config: &crate::config::Config,
        host_name: Option<String>,
    ) -> usize {
        let registry = Registry::from_config(config).await;
        let tools = registry.definitions().len();
        self.reload(registry, config.configured_secrets(), host_name);
        tools
    }

    fn shared_mut(&mut self) -> &mut Shared {
        Arc::get_mut(&mut self.shared).expect("a server is given its settings before it is cloned")
    }

    /// Serve on a unix socket until the process ends, one task per connection.
    pub async fn serve_unix(self, socket: impl AsRef<Path>) -> stable_eyre::Result<()> {
        let socket = socket.as_ref();
        if let Ok(metadata) = std::fs::symlink_metadata(socket) {
            if !metadata.file_type().is_socket() {
                stable_eyre::eyre::bail!("{} exists and is not a socket", socket.display());
            }
            if metadata.uid() as i64 != current_uid() {
                stable_eyre::eyre::bail!("{} belongs to another user", socket.display());
            }
            if answers(socket).await {
                stable_eyre::eyre::bail!(
                    "another tsukuyomi tool server already serves {}",
                    socket.display()
                );
            }
            std::fs::remove_file(socket)?;
        }
        let listener = UnixListener::bind(socket)?;
        // Only this user may connect, and only this user may read the token: either alone
        // would do, and neither is assumed.
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
        let token = match lock_read(&self.shared.token).clone() {
            Some(token) => token,
            None => random_token()?,
        };
        let token_path = token_path(socket);
        std::fs::write(&token_path, format!("{token}\n"))?;
        std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600))?;
        let token: Arc<str> = token.into();

        loop {
            let (stream, _) = listener.accept().await?;
            let connection = self.clone();
            let token = Arc::clone(&token);
            tokio::spawn(async move {
                let (reader, writer) = stream.into_split();
                let _ = connection
                    .serve_frames(
                        LineReader::new(reader),
                        LineWriter::new(writer),
                        HalfClose::Cancel,
                        Some(token),
                    )
                    .await;
            });
        }
    }

    /// Serve the wire over WebSocket on an already-bound TCP listener, one task per
    /// connection, until the process ends.
    ///
    /// `tls` is the mTLS acceptor: the host presents its certificate and requires the
    /// client's, signed by the configured CA. It is optional here so a test or an embedded
    /// caller can serve plaintext on loopback; the shipped configuration always requires
    /// it, because this wire runs the caller's commands.
    pub async fn serve_websocket(
        self,
        listener: TcpListener,
        tls: Option<TlsAcceptor>,
    ) -> stable_eyre::Result<()> {
        loop {
            let (stream, peer) = listener.accept().await?;
            let connection = self.clone();
            let tls = tls.clone();
            let token = self.configured_token();
            tokio::spawn(async move {
                if let Err(error) = connection.serve_websocket_one(stream, tls, token).await {
                    tracing::warn!(%peer, %error, "tool websocket connection ended");
                }
            });
        }
    }

    /// The token this server was explicitly given with [`Server::with_token`], if any.
    ///
    /// The unix transport's own generated token is per connection and is passed to
    /// [`Server::serve_frames`] directly; it is never stored here, or a WebSocket client
    /// sharing the process would be asked for a secret it cannot read.
    fn configured_token(&self) -> Option<Arc<str>> {
        lock_read(&self.shared.token).clone().map(Arc::from)
    }

    /// One WebSocket connection: terminate TLS when configured, accept the handshake,
    /// and serve it until the peer goes away.
    async fn serve_websocket_one(
        self,
        stream: TcpStream,
        tls: Option<TlsAcceptor>,
        token: Option<Arc<str>>,
    ) -> stable_eyre::Result<()> {
        match tls {
            Some(acceptor) => {
                let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
                    .await
                    .map_err(|_| {
                        stable_eyre::eyre::eyre!(
                            "the tls handshake took longer than {HANDSHAKE_TIMEOUT:?}"
                        )
                    })??;
                self.serve_websocket_stream(stream, token).await
            }
            None => self.serve_websocket_stream(stream, token).await,
        }
    }

    /// The WebSocket handshake over an open stream, then the frame loop.
    async fn serve_websocket_stream<S>(
        self,
        stream: S,
        token: Option<Arc<str>>,
    ) -> stable_eyre::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // The wire's own frame bound, so a large tool result is refused by the protocol's
        // limit rather than by tungstenite's smaller default.
        let mut config = WebSocketConfig::default();
        config.max_message_size = Some(MAX_FRAME_BYTES);
        config.max_frame_size = Some(MAX_FRAME_BYTES);
        let socket = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            tokio_tungstenite::accept_async_with_config(stream, Some(config)),
        )
        .await
        .map_err(|_| {
            stable_eyre::eyre::eyre!(
                "the websocket handshake took longer than {HANDSHAKE_TIMEOUT:?}"
            )
        })??;
        let (reader, writer) = websocket(socket);
        self.serve_frames(reader, writer, HalfClose::Cancel, token)
            .await?;
        Ok(())
    }

    /// Serve one client on stdin and stdout, until it stops writing and its calls are done.
    pub async fn serve_stdio(self) -> std::io::Result<()> {
        let stdin = tokio::io::stdin();
        let stdout = tokio::io::stdout();
        let token = self.configured_token();
        self.serve_frames(
            LineReader::new(stdin),
            LineWriter::new(stdout),
            HalfClose::Finish,
            token,
        )
        .await
    }

    /// Serve one client on a pair of byte streams: what the socket and stdio transports
    /// do once they have one.
    pub async fn serve_stream<R, W>(self, reader: R, writer: W) -> std::io::Result<()>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let token = self.configured_token();
        self.serve_frames(
            LineReader::new(reader),
            LineWriter::new(writer),
            HalfClose::Cancel,
            token,
        )
        .await
    }

    /// The one connection loop, told what the end of the client's input means and which
    /// token (if any) its greeting must carry.
    async fn serve_frames<R, W>(
        self,
        mut reader: R,
        writer: W,
        half_close: HalfClose,
        token: Option<Arc<str>>,
    ) -> std::io::Result<()>
    where
        R: FrameReader + 'static,
        W: FrameWriter + 'static,
    {
        let (frames, mut outbox) = mpsc::unbounded_channel::<Frame>();
        let writer_task = tokio::spawn(async move {
            let mut writer = writer;
            while let Some(frame) = outbox.recv().await {
                let Ok(line) = serde_json::to_string(&frame) else {
                    continue;
                };
                if writer.write_frame(line).await.is_err() {
                    break;
                }
            }
            writer.close().await;
        });

        let Some((session, env)) = self.greet(&mut reader, &frames, token.as_deref()).await? else {
            drop(frames);
            let _ = tokio::time::timeout(DRAIN, writer_task).await;
            return Ok(());
        };
        let session = Arc::new(session);
        let env = Arc::new(env);

        // One cancel sender per call in flight: `cancel` fires it, the call's task races it
        // against the tool, and the connection end fires them all.
        let in_flight: Arc<Mutex<HashMap<u64, oneshot::Sender<()>>>> = Arc::default();
        loop {
            let line = match reader.next_frame().await {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(_) => break,
            };
            if line.trim().is_empty() {
                continue;
            }
            if line.len() > MAX_FRAME_BYTES {
                let _ = frames.send(Frame::Bye {
                    reason: format!("a frame longer than {MAX_FRAME_BYTES} bytes"),
                });
                break;
            }
            let frame: Frame = match serde_json::from_str(&line) {
                Ok(frame) => frame,
                Err(error) => {
                    let _ = frames.send(Frame::Bye {
                        reason: format!("a frame this host cannot read: {error}"),
                    });
                    break;
                }
            };
            match frame {
                Frame::Call { id, method, args } => {
                    let (cancel_tx, cancel_rx) = oneshot::channel();
                    in_flight.lock().await.insert(id, cancel_tx);
                    let call = Call {
                        id,
                        method,
                        args,
                        session: Arc::clone(&session),
                        env: Arc::clone(&env),
                        frames: frames.clone(),
                        in_flight: Arc::clone(&in_flight),
                        token: token.clone(),
                    };
                    let server = self.clone();
                    tokio::spawn(async move { server.run_call(call, cancel_rx).await });
                }
                Frame::Cancel { id } => {
                    if let Some(cancel) = in_flight.lock().await.remove(&id) {
                        let _ = cancel.send(());
                    }
                }
                Frame::Hello { .. } => {
                    let _ = frames.send(Frame::Bye {
                        reason: "this host is already greeted".to_string(),
                    });
                    break;
                }
                // A client has no answers to give and no events to send.
                _ => {}
            }
        }

        // A client that hung up is gone; one that stopped writing is waiting for answers.
        if half_close == HalfClose::Finish {
            let deadline = tokio::time::Instant::now() + HALF_CLOSE;
            while !in_flight.lock().await.is_empty() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        for (_, cancel) in in_flight.lock().await.drain() {
            let _ = cancel.send(());
        }
        drop(frames);
        let _ = tokio::time::timeout(DRAIN, writer_task).await;
        Ok(())
    }

    /// The greeting: read the first frame, and answer `welcome` or `bye`.
    ///
    /// `None` means the connection was refused, and the `bye` has been sent.
    async fn greet<R>(
        &self,
        lines: &mut R,
        frames: &mpsc::UnboundedSender<Frame>,
        token: Option<&str>,
    ) -> std::io::Result<Option<(Session, crate::env::Env)>>
    where
        R: FrameReader,
    {
        let first = match tokio::time::timeout(HANDSHAKE_TIMEOUT, lines.next_frame()).await {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => return Ok(None),
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                let _ = frames.send(Frame::Bye {
                    reason: format!("no hello within {HANDSHAKE_TIMEOUT:?}"),
                });
                return Ok(None);
            }
        };
        let frame: Frame = match serde_json::from_str(&first) {
            Ok(frame) => frame,
            Err(error) => {
                let _ = frames.send(Frame::Bye {
                    reason: format!("the first frame is not a hello: {error}"),
                });
                return Ok(None);
            }
        };
        let Frame::Hello {
            protocol,
            token: presented,
            bot,
            cwd,
            shell_env,
        } = frame
        else {
            let _ = frames.send(Frame::Bye {
                reason: "the first frame is not a hello".to_string(),
            });
            return Ok(None);
        };
        if protocol != PROTOCOL {
            let _ = frames.send(Frame::Bye {
                reason: format!("this host speaks protocol {PROTOCOL}, the client {protocol}"),
            });
            return Ok(None);
        }
        if let Some(expected) = token
            && presented.as_deref() != Some(expected)
        {
            let _ = frames.send(Frame::Bye {
                reason: "not the owner of this socket".to_string(),
            });
            return Ok(None);
        }
        let mut session = Session::new(match cwd {
            Some(cwd) => PathBuf::from(cwd),
            None => std::env::current_dir()?,
        });
        session.shell_env = shell_env.unwrap_or_default();
        session.bot = bot;

        let env = crate::env::Env::new(
            session.cwd.clone(),
            session.shell_env.clone(),
            frames.clone(),
        );
        let host_name = self.host_name();
        let registry = self.registry_snapshot();
        let _ = frames.send(Frame::Welcome {
            protocol: PROTOCOL,
            uid: current_uid(),
            pots: self.shared.version.clone(),
            commands: commands(),
            host_name: Some(host_name),
            tools: registry.definitions(),
        });
        Ok(Some((session, env)))
    }

    /// One call: dispatch it, answer it, and keep the connection's book in order.
    async fn run_call(&self, call: Call, cancel: oneshot::Receiver<()>) {
        let Call {
            id,
            method,
            args,
            session,
            env,
            frames,
            in_flight,
            token,
        } = call;
        // This session's masker: the host's known values over the shell environment the
        // client greeted with. One per call, over the same values the registry masks
        // with, plus this host's config file and the transport's token. Both this and the
        // registry below are snapshots taken here: a reload mid-call swaps what the
        // next call sees, never what this one is running on.
        let registry = self.registry_snapshot();
        let token_masker =
            crate::mask::Masker::with_values(token.as_deref().map(str::to_string));
        let masker = Arc::new(
            self.effective_masker()
                .merged(&token_masker)
                .merged(&crate::mask::masker_for_session(&session.shell_env)),
        );
        let (events, mut streamed) = mpsc::unbounded_channel::<(crate::tools::Stream, String)>();
        // Output is forwarded from its own task, and joined before the answer, so a
        // client reading the wire sees a call's events before its result. Each stream
        // is masked as it flows, with a tail held back across chunks so a secret split
        // between two chunks is still masked whole; what is held is flushed, masked,
        // when the call's output ends.
        let events_out = frames.clone();
        let stream_masker = Arc::clone(&masker);
        let forward = tokio::spawn(async move {
            let mut streams = [stream_masker.stream(), stream_masker.stream()];
            while let Some((stream, text)) = streamed.recv().await {
                let masked = streams[match stream {
                    crate::tools::Stream::Stdout => 0,
                    crate::tools::Stream::Stderr => 1,
                }]
                .write(&text);
                if masked.is_empty() {
                    continue;
                }
                let _ = events_out.send(Frame::Event {
                    id,
                    event: "output".to_string(),
                    stream: Some(stream.as_str().to_string()),
                    text: Some(masked),
                    change: None,
                });
            }
            for (index, name) in ["stdout", "stderr"].iter().enumerate() {
                let flushed = streams[index].flush();
                if !flushed.is_empty() {
                    let _ = events_out.send(Frame::Event {
                        id,
                        event: "output".to_string(),
                        stream: Some(name.to_string()),
                        text: Some(flushed),
                        change: None,
                    });
                }
            }
        });
        // The environment surface's binary reads return base64 bytes to a runtime, not
        // text for a model; masking them would corrupt the transfer, so they alone pass
        // the wire unmasked. Every other method's answer is masked below.
        let binary_reply = matches!(method.as_str(), "readBinaryFile" | "readHandleBytes");

        let outcome = tokio::select! {
            outcome = Self::dispatch(&registry, id, &method, args, &session, &env, Some(&events)) => outcome,
            _ = cancel => Err(ToolError::execution("aborted", "the call was cancelled")),
        };
        drop(events);
        let _ = forward.await;

        let frame = match outcome {
            Ok(value) => Frame::Result {
                id,
                ok: true,
                value: Some(if binary_reply {
                    value
                } else {
                    masker.mask_value(&value)
                }),
                error: None,
            },
            Err(error) => Frame::Result {
                id,
                ok: false,
                value: None,
                error: Some(WireError {
                    kind: error.kind.as_str().to_string(),
                    code: error.code,
                    // The message is output and masked like it; the path and spill path
                    // are locators the caller must still follow, and stay as they are.
                    message: masker.mask(&error.message),
                    path: error.path,
                    spill_path: error.spill_path,
                }),
            },
        };
        let _ = frames.send(frame);
        in_flight.lock().await.remove(&id);
    }

    /// The method table, over the registry snapshot the call started with. No
    /// receiver: everything it needs arrives as an argument, the snapshot included.
    async fn dispatch(
        registry: &Registry,
        id: u64,
        method: &str,
        args: Option<Value>,
        session: &Session,
        env: &crate::env::Env,
        events: Option<&EventSender>,
    ) -> Result<Value, ToolError> {
        match method {
            "tool.list" => serde_json::to_value::<Vec<ToolDef>>(registry.definitions())
                .map_err(|error| ToolError::protocol(format!("the tool list: {error}"))),
            "tool.call" => {
                let args = args.unwrap_or_else(|| json!({}));
                let name = args
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| ToolError::protocol("tool.call needs a tool name"))?;
                let arguments = match args.get("arguments") {
                    Some(arguments) => arguments.clone(),
                    None => json!({}),
                };
                registry.call(name, &arguments, session, events).await
            }
            // the environment surface: a runtime in a container, or on another machine,
            // asks the host to be its `ExecutionEnv`.
            other if crate::env::METHODS.contains(&other) => {
                let args = args.unwrap_or_else(|| json!({}));
                env.call(id, other, &args, events).await
            }
            other => Err(ToolError::protocol(format!("no such method: {other}"))),
        }
    }
}

/// One call in flight, as the task that answers it sees it.
struct Call {
    id: u64,
    method: String,
    args: Option<Value>,
    session: Arc<Session>,
    env: Arc<crate::env::Env>,
    frames: mpsc::UnboundedSender<Frame>,
    in_flight: Arc<Mutex<HashMap<u64, oneshot::Sender<()>>>>,
    /// The transport token this connection greeted with, masked from its output like the
    /// rest of this host's known values.
    token: Option<Arc<str>>,
}

/// `<socket>.token`: where the token that goes beside the socket lives.
pub fn token_path(socket: &Path) -> PathBuf {
    let mut path = socket.as_os_str().to_owned();
    path.push(".token");
    PathBuf::from(path)
}

/// This process's uid.
///
/// From `/proc/self` rather than `getuid()`, because the workspace forbids `unsafe` and a
/// libc call without it needs another crate. On a Linux host where this server is meant to
/// run, the owner of this process is the owner of `/proc/self`.
fn current_uid() -> i64 {
    std::fs::metadata("/proc/self")
        .map(|metadata| metadata.uid() as i64)
        .unwrap_or(-1)
}

/// A token only this user can read: 32 bytes of `/dev/urandom`, base64url.
fn random_token() -> std::io::Result<String> {
    use base64::Engine;
    use std::io::Read;
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

/// Whether something already answers on this socket.
async fn answers(socket: &Path) -> bool {
    matches!(
        tokio::time::timeout(Duration::from_millis(500), UnixStream::connect(socket)).await,
        Ok(Ok(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reload replaces the configured secrets whole: a value from a config that is
    /// gone stops being masked (it is no longer this host's secret to keep), the new
    /// config's values are masked, and the host name follows the reload. Merging
    /// instead of replacing would keep masking a removed server's secrets forever.
    #[test]
    fn a_reload_replaces_the_configured_secrets_and_the_host_name() {
        let server =
            Server::new("before").with_secret_values(["old-configured-secret".to_string()]);
        assert_eq!(
            server
                .effective_masker()
                .mask("say old-configured-secret aloud"),
            "say [secret] aloud"
        );

        server.reload(
            Registry::builtin(),
            ["new-configured-secret".to_string()],
            Some("after".to_string()),
        );

        let masker = server.effective_masker();
        assert_eq!(
            masker.mask("say new-configured-secret aloud"),
            "say [secret] aloud"
        );
        assert_eq!(
            masker.mask("say old-configured-secret aloud"),
            "say old-configured-secret aloud",
            "the old configured value dropped out with the reload"
        );
        assert_eq!(server.host_name(), "after");
    }
}
