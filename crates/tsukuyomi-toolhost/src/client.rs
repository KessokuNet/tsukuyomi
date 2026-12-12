//! The client end of the socket: connect, greet, call, cancel.
//!
//! A connection is one unix socket, **shared by every caller at once**. The wire numbers its
//! calls and the host answers each one when it finishes, so calls cross freely: a reader task
//! hands each `result` to whoever is waiting on its id, and a ten-minute `bash` in one channel
//! holds up no other channel's `read`. `event` frames are read and dropped; a tool call has
//! no streamed output, only an answer.
//!
//! When the connection ends — the host said `bye`, closed, or sent what is not a frame —
//! every call still waiting is told, and so is every call made after ([`Connection::ended`]).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as Shared};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;

use crate::error::{Error, Result};
use crate::protocol::{Frame, MAX_FRAME_BYTES, PROTOCOL};

/// How long the greeting may take.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Who the client is, as the host's first frame says it.
#[derive(Debug, Clone, Default)]
pub struct Hello {
    /// The bot whose commands these are.
    pub bot: Option<String>,
    /// Where the client's files are, as the host should see them.
    pub cwd: Option<String>,
    /// The environment the client's shell commands get.
    pub shell_env: Option<std::collections::BTreeMap<String, String>>,
    /// The token, when it is not the one beside the socket (<socket>.token).
    pub token: Option<String>,
}

/// What the host said when it accepted the connection.
#[derive(Debug, Clone)]
pub struct Welcome {
    /// The host's uid.
    pub uid: i64,
    /// The host's version.
    pub pots: String,
    /// The methods the host serves.
    pub commands: Vec<String>,
    /// What the host calls itself, when it said: the prefix the agent gives its tools.
    pub host_name: Option<String>,
    /// The tools the host described in the greeting; empty when it describes none and the
    /// catalog has to be asked for with `tool.list`.
    pub tools: Vec<tsukuyomi_core::ToolDef>,
}

/// A greeted connection to a tool host, which any number of callers may share.
pub struct Connection {
    writer: Mutex<OwnedWriteHalf>,
    next_id: AtomicU64,
    welcome: Welcome,
    waiting: Arc<Shared<Waiting>>,
    reader: JoinHandle<()>,
}

/// The calls waiting for an answer, and why the connection ended once it has.
#[derive(Default)]
struct Waiting {
    calls: HashMap<u64, Pending>,
    ended: Option<Ended>,
}

/// One call's waiter: its method, for the error, and where its answer goes.
struct Pending {
    method: String,
    answer: oneshot::Sender<Result<serde_json::Value>>,
}

/// Why a connection ended, kept so every later call can be told.
#[derive(Clone, Debug)]
enum Ended {
    Closed,
    Refused(String),
    Broken(String),
}

impl Ended {
    fn error(&self) -> Error {
        match self {
            Self::Closed => Error::Closed,
            Self::Refused(reason) => Error::Refused {
                reason: reason.clone(),
            },
            Self::Broken(reason) => Error::Protocol {
                reason: reason.clone(),
            },
        }
    }
}

impl Waiting {
    /// End the connection: remember why, and tell every call still waiting.
    fn end(&mut self, why: Ended) {
        for (_, pending) in self.calls.drain() {
            let _ = pending.answer.send(Err(why.error()));
        }
        self.ended.get_or_insert(why);
    }
}

impl Connection {
    /// Connect to the socket at `socket` and greet it.
    ///
    /// The token is read from `<socket>.token` — beside the socket, mode 0600, which
    /// together with the socket's own mode is the whole of the authentication — unless
    /// `hello.token` names another.
    pub async fn connect(socket: impl AsRef<Path>, hello: Hello) -> Result<Self> {
        let socket = socket.as_ref();
        let token = match hello.token.clone() {
            Some(token) => Some(token),
            None => read_token(&token_path(socket)).await?,
        };
        let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, UnixStream::connect(socket))
            .await
            .map_err(|_| Error::Protocol {
                reason: format!("connecting to {} took too long", socket.display()),
            })?
            .map_err(|error| Error::Io {
                path: socket.display().to_string(),
                source: error,
            })?;
        let (read_half, mut writer) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        write(
            &mut writer,
            &Frame::Hello {
                protocol: PROTOCOL,
                token,
                bot: hello.bot,
                cwd: hello.cwd,
                shell_env: hello.shell_env,
            },
        )
        .await?;
        let greeting = tokio::time::timeout(HANDSHAKE_TIMEOUT, read(&mut reader))
            .await
            .map_err(|_| Error::Protocol {
                reason: format!(
                    "the host did not answer within {HANDSHAKE_TIMEOUT:?} while waiting for \
                     the greeting"
                ),
            })??;
        let welcome = match greeting {
            Frame::Welcome {
                protocol,
                uid,
                pots,
                commands,
                host_name,
                tools,
            } => {
                if protocol != PROTOCOL {
                    return Err(Error::Protocol {
                        reason: format!(
                            "the host speaks protocol {protocol}, this client speaks {PROTOCOL}"
                        ),
                    });
                }
                Welcome {
                    uid,
                    pots,
                    commands,
                    host_name,
                    tools,
                }
            }
            Frame::Bye { reason } => return Err(Error::Refused { reason }),
            other => {
                return Err(Error::Protocol {
                    reason: format!("expected a greeting, got {other:?}"),
                });
            }
        };

        let waiting = Arc::new(Shared::new(Waiting::default()));
        let reader = tokio::spawn(answers(reader, Arc::clone(&waiting)));
        Ok(Self {
            writer: Mutex::new(writer),
            next_id: AtomicU64::new(1),
            welcome,
            waiting,
            reader,
        })
    }

    /// What the host said it is.
    pub fn welcome(&self) -> &Welcome {
        &self.welcome
    }

    /// Whether the connection has ended, so a new one is needed for the next call.
    pub fn ended(&self) -> bool {
        self.waiting().ended.is_some()
    }

    /// Make one call and wait for its answer; other calls may run on the connection meanwhile.
    ///
    /// A call that outlives `timeout` is cancelled on the host and answered with an error.
    pub async fn call(
        &self,
        method: &str,
        args: Option<serde_json::Value>,
        timeout: Duration,
    ) -> Result<serde_json::Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, answered) = oneshot::channel();
        {
            let mut waiting = self.waiting();
            if let Some(ended) = &waiting.ended {
                return Err(ended.error());
            }
            let method = method.to_string();
            waiting.calls.insert(id, Pending { method, answer });
        }
        let call = Frame::Call {
            id,
            method: method.to_string(),
            args,
        };
        if let Err(error) = self.send(&call).await {
            self.waiting().calls.remove(&id);
            return Err(error);
        }
        match tokio::time::timeout(timeout, answered).await {
            Ok(Ok(answer)) => answer,
            // The reader task is gone without a word, which only an ended connection does.
            Ok(Err(_)) => Err(Error::Closed),
            Err(_) => {
                self.waiting().calls.remove(&id);
                let _ = self.cancel(id).await;
                Err(Error::Protocol {
                    reason: format!(
                        "the host did not answer within {timeout:?} while waiting for {method}"
                    ),
                })
            }
        }
    }

    /// Ask the host to stop the call `id`; the answer to it may still arrive.
    pub async fn cancel(&self, id: u64) -> Result<()> {
        self.send(&Frame::Cancel { id }).await
    }

    async fn send(&self, frame: &Frame) -> Result<()> {
        let sent = write(&mut *self.writer.lock().await, frame).await;
        if let Err(Error::Io { .. }) = &sent {
            self.waiting().end(Ended::Closed);
        }
        sent
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.waiting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Drop for Connection {
    /// Hang up: the reader stops, and with both halves gone the host sees the end of input.
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Read frames until the connection ends, handing each answer to its caller.
async fn answers(mut reader: BufReader<OwnedReadHalf>, waiting: Arc<Shared<Waiting>>) {
    let lock = || {
        waiting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    };
    let why = loop {
        match read(&mut reader).await {
            Ok(Frame::Result {
                id,
                ok,
                value,
                error,
            }) => {
                // An answer nobody waits for is one whose caller gave up; it is dropped.
                let Some(pending) = lock().calls.remove(&id) else {
                    continue;
                };
                let answer = if ok {
                    Ok(value.unwrap_or(serde_json::Value::Null))
                } else {
                    Err(Error::Call {
                        method: pending.method,
                        wire: error.map(Box::new),
                    })
                };
                let _ = pending.answer.send(answer);
            }
            Ok(Frame::Event { .. }) => {}
            Ok(Frame::Bye { reason }) => break Ended::Refused(reason),
            Ok(other) => break Ended::Broken(format!("expected an answer, got {other:?}")),
            Err(Error::Closed) => break Ended::Closed,
            Err(error) => break Ended::Broken(error.to_string()),
        }
    };
    lock().end(why);
}

async fn write(writer: &mut OwnedWriteHalf, frame: &Frame) -> Result<()> {
    let io = |source| Error::Io {
        path: "the tool-host socket".to_string(),
        source,
    };
    let mut line = serde_json::to_string(frame)?;
    line.push('\n');
    writer.write_all(line.as_bytes()).await.map_err(io)?;
    writer.flush().await.map_err(io)
}

async fn read(reader: &mut BufReader<OwnedReadHalf>) -> Result<Frame> {
    let mut line = String::new();
    let read = reader
        .read_line(&mut line)
        .await
        .map_err(|error| Error::Io {
            path: "the tool-host socket".to_string(),
            source: error,
        })?;
    if read == 0 {
        return Err(Error::Closed);
    }
    if line.len() > MAX_FRAME_BYTES {
        return Err(Error::Protocol {
            reason: format!("the host sent a frame longer than {MAX_FRAME_BYTES} bytes"),
        });
    }
    Ok(serde_json::from_str(line.trim_end())?)
}

/// The socket a tool server listens on without being told: the user's runtime directory,
/// beside the gateway's sockets.
pub fn default_socket() -> PathBuf {
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("tsukuyomi-tools.sock");
    }
    match runtime_directory() {
        Some(runtime) => runtime.join("tsukuyomi-tools.sock"),
        None => PathBuf::from("/tmp/tsukuyomi-tools.sock"),
    }
}

/// `/run/user/<uid>`, for a process started without the session's environment (an
/// `ssh host command`, a unit that did not import it): the directory is the one the user's
/// uid names, not a guess.
#[cfg(unix)]
fn runtime_directory() -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let uid = std::fs::metadata("/proc/self").ok()?.uid();
    Some(PathBuf::from(format!("/run/user/{uid}")))
}

#[cfg(not(unix))]
fn runtime_directory() -> Option<PathBuf> {
    None
}

/// `<socket>.token`: where the token that goes beside the socket is kept.
pub fn token_path(socket: &Path) -> PathBuf {
    let mut path = socket.as_os_str().to_owned();
    path.push(".token");
    PathBuf::from(path)
}

async fn read_token(path: &Path) -> Result<Option<String>> {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => Ok(Some(contents.trim().to_string())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(Error::Io {
            path: path.display().to_string(),
            source: error,
        }),
    }
}
