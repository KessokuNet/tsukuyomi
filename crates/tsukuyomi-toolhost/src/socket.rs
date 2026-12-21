//! A [`ToolHost`] whose tools are served over the socket.
//!
//! # What is the gateway's and what is ours
//!
//! The framing, the token beside the socket and the `hello`/`welcome` handshake are the gateway's
//! and the client here
//! speaks them unchanged.
//!
//! The two *methods* this host calls are not the gateway's yet: the live host serves the
//! execution environment — `exec`, `readTextFile`, `writeFile`, `listDir`, `watch`, … —
//! and has no "list the agent's tools" or "run the agent's tool" method. Those arrived on
//! the gateway after the socket was written, and are still moving. So `tool.list` and
//! `tool.call` are this crate's convention over the gateway's framing, named in
//! [`Methods`] so a host that picks other names can be reached without a recompile, and
//! the day the host grows a real tool surface the default names change in one line.
//!
//! ```text
//! → {"type":"hello","protocol":1,"token":"…","bot":"kaguya"}
//! ← {"type":"welcome","protocol":1,"uid":700,"pots":"…","commands":["exec","tool.list","tool.call"],
//!    "host_name":"kikuri","tools":[{"name":"bash","description":"…","parameters":{}}]}
//! → {"type":"call","id":1,"method":"tool.list"}
//! ← {"type":"result","id":1,"ok":true,"value":[{"name":"bash","description":"…","parameters":{}}]}
//! → {"type":"call","id":2,"method":"tool.call","args":{"name":"bash","arguments":{"command":"ls"}}}
//! ← {"type":"result","id":2,"ok":true,"value":{"stdout":"…"}}
//! ```

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tsukuyomi_core::{Error as CoreError, Result as CoreResult, ToolDef, ToolHost};

use crate::client::{Connection, Hello};
use crate::error::Error;

/// How long one tool call may take before the client gives up waiting.
///
/// Generous on purpose: a `bash` call that builds something is a legitimate tool call, and
/// a caller that needs a shorter deadline should say so per host rather than be surprised.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(600);

/// The two methods a tsukuyomi tool host answers. See the [module docs](self) for why they
/// are not the gateway's yet.
#[derive(Debug, Clone)]
pub struct Methods {
    /// The method that lists tool definitions.
    pub list: String,
    /// The method that runs one.
    pub call: String,
}

impl Default for Methods {
    fn default() -> Self {
        Self {
            list: "tool.list".to_string(),
            call: "tool.call".to_string(),
        }
    }
}

/// A tool host reached over its socket.
///
/// Every turn of every context shares it, and none waits for another's call: the connection
/// carries them all at once. When the connection ends — the host restarted, say — the calls
/// in flight fail, and the next call opens a new connection; a call is never sent twice,
/// because a `bash` that ran once must not run again.
pub struct SocketToolHost {
    connection: Mutex<Arc<Connection>>,
    /// Where to connect again, when the host was reached by [`SocketToolHost::connect`].
    again: Option<(PathBuf, Hello)>,
    methods: Methods,
    call_timeout: Duration,
    /// The definitions the host gave, asked for once per connection: a run advertises the
    /// same tools for every turn it takes.
    definitions: Mutex<Option<Vec<ToolDef>>>,
}

impl SocketToolHost {
    /// A host on an open connection, which is not opened again once it ends.
    pub fn new(connection: Connection) -> Self {
        Self {
            connection: Mutex::new(Arc::new(connection)),
            again: None,
            methods: Methods::default(),
            call_timeout: DEFAULT_CALL_TIMEOUT,
            definitions: Mutex::new(None),
        }
    }

    /// Connect to the socket at `socket` and greet it; see [`Connection::connect`]. The
    /// connection is opened again, the same way, when it ends.
    pub async fn connect(socket: impl AsRef<Path>, hello: Hello) -> Result<Self, Error> {
        let socket = socket.as_ref().to_path_buf();
        let connection = Connection::connect(&socket, hello.clone()).await?;
        Ok(Self {
            again: Some((socket, hello)),
            ..Self::new(connection)
        })
    }

    /// Use other method names than [`Methods::default`].
    pub fn with_methods(mut self, methods: Methods) -> Self {
        self.methods = methods;
        self
    }

    /// Wait this long for one call instead of [`DEFAULT_CALL_TIMEOUT`].
    pub fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = timeout;
        self
    }

    /// What the host calls itself in its greeting, when it said: the name a merged catalog
    /// prefixes its tools with.
    pub async fn host_name(&self) -> Option<String> {
        self.connection().await.ok()?.welcome().host_name.clone()
    }

    /// The live connection: the one there is, or a new one when it has ended and the host
    /// can be reached again. The lock is held only while connecting, never during a call.
    async fn connection(&self) -> CoreResult<Arc<Connection>> {
        let mut current = self.connection.lock().await;
        if current.ended()
            && let Some((socket, hello)) = &self.again
        {
            let fresh = Connection::connect(socket, hello.clone())
                .await
                .map_err(tool_host_error)?;
            *current = Arc::new(fresh);
            // A host that came back may serve other tools than the one that left.
            *self.definitions.lock().await = None;
        }
        Ok(Arc::clone(&current))
    }
}

#[async_trait]
impl ToolHost for SocketToolHost {
    async fn definitions(&self) -> CoreResult<Vec<ToolDef>> {
        let connection = self.connection().await?;
        let mut cached = self.definitions.lock().await;
        if let Some(definitions) = cached.as_ref() {
            return Ok(definitions.clone());
        }
        // A host that greeted with its catalog has answered already; `tool.list` is for the
        // ones that greet with the gateway's frames alone.
        let greeted = connection.welcome().tools.clone();
        let definitions = if greeted.is_empty() {
            let value = connection
                .call(&self.methods.list, None, self.call_timeout)
                .await
                .map_err(tool_host_error)?;
            serde_json::from_value(value).map_err(|error| {
                CoreError::Tool(format!(
                    "the host's tool list is not tool definitions: {error}"
                ))
            })?
        } else {
            greeted
        };
        *cached = Some(definitions.clone());
        Ok(definitions)
    }

    async fn execute(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> CoreResult<serde_json::Value> {
        let args = serde_json::json!({ "name": name, "arguments": arguments });
        self.connection()
            .await?
            .call(&self.methods.call, Some(args), self.call_timeout)
            .await
            .map_err(tool_host_error)
    }
}

fn tool_host_error(error: Error) -> CoreError {
    CoreError::Tool(error.to_string())
}
