//! The client end of the socket: connect, greet, call, cancel.
//!
//! A connection is one unix socket and one number counter. Calls are strictly
//! request/answer on one connection — the wire allows them to cross, but a tool host has
//! one caller and serialising here keeps the state of "which answer am I waiting for"
//! trivial. `event` frames are read and dropped ([`Connection::call`] says so); a tool call
//! has no streamed output, only an answer.

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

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

/// A greeted connection to a tool host.
pub struct Connection {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    next_id: u64,
    welcome: Welcome,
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
        let (read_half, write_half) = stream.into_split();
        let mut connection = Self {
            reader: BufReader::new(read_half),
            writer: write_half,
            next_id: 1,
            welcome: Welcome {
                uid: -1,
                pots: String::new(),
                commands: Vec::new(),
                host_name: None,
                tools: Vec::new(),
            },
        };

        connection
            .send(Frame::Hello {
                protocol: PROTOCOL,
                token,
                bot: hello.bot,
                cwd: hello.cwd,
                shell_env: hello.shell_env,
            })
            .await?;

        let frame = connection
            .receive(HANDSHAKE_TIMEOUT, "the greeting")
            .await?;
        match frame {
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
                connection.welcome = Welcome {
                    uid,
                    pots,
                    commands,
                    host_name,
                    tools,
                };
                Ok(connection)
            }
            Frame::Bye { reason } => Err(Error::Refused { reason }),
            other => Err(Error::Protocol {
                reason: format!("expected a greeting, got {other:?}"),
            }),
        }
    }

    /// What the host said it is.
    pub fn welcome(&self) -> &Welcome {
        &self.welcome
    }

    /// Make one call and wait for its answer.
    ///
    /// `event` frames that arrive first are dropped: this client makes tool calls, which
    /// answer in one frame, and a caller that needs a command's output as it comes is not
    /// this one.
    pub async fn call(
        &mut self,
        method: &str,
        args: Option<serde_json::Value>,
        timeout: Duration,
    ) -> Result<serde_json::Value> {
        let id = self.next_id;
        self.next_id += 1;
        self.send(Frame::Call {
            id,
            method: method.to_string(),
            args,
        })
        .await?;

        loop {
            let frame = self.receive(timeout, method).await?;
            match frame {
                Frame::Result {
                    id: answer,
                    ok,
                    value,
                    error,
                } if answer == id => {
                    if ok {
                        return Ok(value.unwrap_or(serde_json::Value::Null));
                    }
                    return Err(Error::Call {
                        method: method.to_string(),
                        wire: error.map(Box::new),
                    });
                }
                Frame::Event { .. } => continue,
                Frame::Bye { reason } => return Err(Error::Refused { reason }),
                other => {
                    return Err(Error::Protocol {
                        reason: format!("expected the answer to call {id}, got {other:?}"),
                    });
                }
            }
        }
    }

    /// Ask the host to stop the call `id`; the answer to it may still arrive.
    pub async fn cancel(&mut self, id: u64) -> Result<()> {
        self.send(Frame::Cancel { id }).await
    }

    async fn send(&mut self, frame: Frame) -> Result<()> {
        let mut line = serde_json::to_string(&frame)?;
        line.push('\n');
        self.writer
            .write_all(line.as_bytes())
            .await
            .map_err(|error| Error::Io {
                path: "the tool-host socket".to_string(),
                source: error,
            })?;
        self.writer.flush().await.map_err(|error| Error::Io {
            path: "the tool-host socket".to_string(),
            source: error,
        })
    }

    async fn receive(&mut self, timeout: Duration, waiting_for: &str) -> Result<Frame> {
        let mut line = String::new();
        let read = tokio::time::timeout(timeout, self.reader.read_line(&mut line))
            .await
            .map_err(|_| Error::Protocol {
                reason: format!(
                    "the host did not answer within {timeout:?} while waiting for {waiting_for}"
                ),
            })?;
        let read = read.map_err(|error| Error::Io {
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
}

/// `<socket>.token`: where pots keeps the token that goes beside the socket.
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
