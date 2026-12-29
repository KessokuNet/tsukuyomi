//! The MCP servers a host runs itself.
//!
//! A tool server on a machine is the natural place for the MCP servers that belong to that
//! machine: the one with the database socket, the one with the printer, the one that needs
//! this host's credentials. The agent's side only has to merge catalogs, so this side
//! advertises each of their tools as `<server>.<tool>` and answers `tool.call` for it by
//! proxying the call.
//!
//! The client is `rmcp`'s (`3.12`), which is the reference SDK and speaks the protocol's
//! current revision, so a server this host starts is a server anything else can start too.
//! Child-process servers (`command`, `args`, `env`) and streamable-HTTP endpoints (`url`)
//! are both wired through that client, and both are connected when the host starts: a
//! server that will not connect is reported and left out of the catalog either way.
//!
//! An HTTP endpoint is authorized one of three ways, never more than one: a bearer token
//! read from the variable or file the config names, or OAuth ([`crate::oauth`]) — the
//! `authorization_code` grant, logged in once with `tsk mcp auth` (the toolserver binary's
//! `mcp login` alias) and refreshed from its
//! `credentials_file`, or the `client_credentials` grant, exchanged directly and
//! re-exchanged when rejected. Naming both a bearer token and oauth settings is refused
//! in the config.
//!
//! ```toml
//! [[mcp]]
//! name = "surrealdb"
//! command = "surreal-mcp-server"
//! args = ["--endpoint", "http://127.0.0.1:8000"]
//!
//! [[mcp]]
//! name = "exa"
//! url = "https://mcp.exa.ai/mcp"
//! bearer_token_env = "EXA_API_KEY"
//!
//! [[mcp]]
//! name = "remote"
//! url = "https://mcp.example.com/mcp"
//!
//! [mcp.oauth]
//! grant = "authorization_code"
//! credentials_file = "remote.credentials.json"
//!
//! [[mcp]]
//! name = "service"
//! url = "https://mcp.example.com/mcp"
//!
//! [mcp.oauth]
//! grant = "client_credentials"
//! client_id = "my-client"
//! client_secret_env = "SERVICE_CLIENT_SECRET"
//! scopes = ["mcp"]
//! ```

use std::sync::Arc;

use rmcp::ServiceExt;
use rmcp::model::CallToolRequestParams;
use rmcp::service::{Peer, RoleClient, RunningService};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use serde_json::{Map, Value};
use stable_eyre::eyre::eyre;
use tsukuyomi_core::ToolDef;

use crate::config::{McpServerConfig, OAuthGrant, Transport};
use crate::tools::{RunFuture, Session, Tool, ToolError};

/// The MCP servers one host runs, and their tools.
pub struct McpHost {
    servers: Vec<Server>,
}

struct Server {
    /// The prefix its tools are advertised under.
    name: String,
    /// The running connection. Kept for its lifetime, not called through: [`Self::peer`] is
    /// the same connection without the join handle.
    _running: RunningService<RoleClient, ()>,
    peer: Peer<RoleClient>,
    /// Its tools as they were listed at startup.
    tools: Vec<rmcp::model::Tool>,
}

impl std::fmt::Debug for McpHost {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_list()
            .entries(self.servers.iter().map(|server| &server.name))
            .finish()
    }
}

impl McpHost {
    /// Connect every server the config names.
    ///
    /// A server that will not start is not a reason to refuse to serve the host's own
    /// tools: it is reported on stderr and left out, and the catalog says what is really
    /// there rather than what was asked for.
    pub async fn connect(configs: &[McpServerConfig]) -> Self {
        let mut servers = Vec::new();
        for config in configs {
            match connect_one(config).await {
                Ok(server) => {
                    eprintln!("mcp {}: {} tools", server.name, server.tools.len());
                    servers.push(server);
                }
                Err(error) => {
                    // Masked before it is printed: a refused endpoint's error can carry
                    // the URL it refused, credentials and all, and stderr is a log.
                    eprintln!(
                        "mcp {}: not connected, {}",
                        config.name,
                        crate::mask::mask_tokens(&error.to_string())
                    );
                }
            }
        }
        Self { servers }
    }

    /// The tools of every server, named `<server>.<tool>`.
    pub fn definitions(&self) -> Vec<ToolDef> {
        self.catalog()
            .into_iter()
            .map(|(_, _, definition)| definition)
            .collect()
    }

    /// The same tools with what a call needs to reach them: the server's name and the
    /// tool's own name, which the advertised name no longer spells out.
    pub fn catalog(&self) -> Vec<(String, String, ToolDef)> {
        let mut catalog = Vec::new();
        for server in &self.servers {
            for tool in &server.tools {
                catalog.push((
                    server.name.clone(),
                    tool.name.to_string(),
                    ToolDef::new(
                        format!("{}__{}", sanitize(&server.name), sanitize(&tool.name)),
                        tool.description
                            .as_deref()
                            .map(str::to_string)
                            .unwrap_or_default(),
                        Value::Object((*tool.input_schema).clone()),
                    ),
                ));
            }
        }
        catalog
    }

    /// Call one of those tools, by the server's name and the tool's own.
    pub async fn call(
        &self,
        server: &str,
        tool: &str,
        arguments: &Value,
    ) -> Result<Value, ToolError> {
        let found = self
            .servers
            .iter()
            .find(|each| each.name == server)
            .ok_or_else(|| ToolError::protocol(format!("no such MCP server: {server}")))?;
        let arguments: Option<Map<String, Value>> = match arguments {
            Value::Null => None,
            Value::Object(map) => Some(map.clone()),
            _ => {
                return Err(ToolError::protocol(format!(
                    "MCP tool {server}.{tool} takes an object of arguments"
                )));
            }
        };
        let mut params = CallToolRequestParams::new(tool.to_string());
        params.arguments = arguments;
        let result =
            found.peer.call_tool(params).await.map_err(|error| {
                ToolError::execution("mcp", format!("{server}.{tool}: {error}"))
            })?;

        // One text block and nothing structured is the tool answering in prose: hand the
        // text on as it is. Anything else keeps MCP's own shape, so nothing is lost.
        if let Some(text) = single_text(&result.content)
            && result.structured_content.is_none()
        {
            return Ok(Value::String(text));
        }
        serde_json::to_value(&result)
            .map_err(|error| ToolError::execution("mcp", format!("{server}.{tool}: {error}")))
    }
}

/// One MCP tool, as [`crate::tools::Registry`] serves it.
///
/// The definition is kept rather than rebuilt: the server described the tool once, at
/// startup, and that description is what the registry advertises.
pub(crate) struct McpTool {
    host: Arc<McpHost>,
    definition: ToolDef,
    server: String,
    tool: String,
}

impl McpTool {
    /// The tool `server`/`tool` on `host`, with the definition it was listed under.
    pub(crate) fn new(
        host: Arc<McpHost>,
        definition: ToolDef,
        server: String,
        tool: String,
    ) -> Self {
        Self {
            host,
            definition,
            server,
            tool,
        }
    }
}

impl Tool for McpTool {
    fn definition(&self) -> ToolDef {
        self.definition.clone()
    }

    fn call<'a>(
        &'a self,
        _session: &'a Session,
        arguments: &'a Value,
        _events: Option<&'a crate::tools::EventSender>,
    ) -> RunFuture<'a> {
        Box::pin(async move { self.host.call(&self.server, &self.tool, arguments).await })
    }
}

/// Make a name safe for providers that only accept `[a-zA-Z0-9_-]`: anything
/// else becomes an underscore, and the server/tool boundary is `__`.
fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// The text of a result's only content block, when it has exactly one and it is text.
fn single_text(content: &[rmcp::model::ContentBlock]) -> Option<String> {
    match content {
        [rmcp::model::ContentBlock::Text(text)] => Some(text.text.clone()),
        _ => None,
    }
}

/// Start one server and list its tools.
async fn connect_one(config: &McpServerConfig) -> stable_eyre::Result<Server> {
    let transport = config.transport()?;
    let running = match transport {
        Transport::ChildProcess { command } => {
            let mut child = tokio::process::Command::new(&command);
            child.args(&config.args).envs(&config.env);
            // The child speaks MCP on its own stdin and stdout; its stderr is its own
            // business and is inherited, so a server that fails says why.
            let transport = TokioChildProcess::new(child)
                .map_err(|error| eyre!("starting {command}: {error}"))?;
            ().serve(transport)
                .await
                .map_err(|error| eyre!("{command} did not speak MCP: {error}"))?
        }
        Transport::Http { url } => {
            if let Some(oauth) = &config.oauth {
                // OAuth endpoints are built by `oauth`: discovery, the stored
                // or exchanged token, and (for client_credentials) renewal on
                // rejection all live there. Errors flow back through eyre and
                // are masked by `connect` before printing, like every other
                // failure here.
                match oauth.grant {
                    OAuthGrant::AuthorizationCode => {
                        let transport =
                            crate::oauth::authorization_code_transport(config, &url).await?;
                        ().serve(transport)
                            .await
                            .map_err(|error| eyre!("{url} did not speak MCP: {error}"))?
                    }
                    OAuthGrant::ClientCredentials => {
                        let transport =
                            crate::oauth::client_credentials_transport(config, &url).await?;
                        ().serve(transport)
                            .await
                            .map_err(|error| eyre!("{url} did not speak MCP: {error}"))?
                    }
                }
            } else {
                // rmcp's streamable-HTTP client over reqwest: it owns the session,
                // the JSON or SSE response to each POST, and the bearer token, which
                // its `auth_header` sends as `Authorization: Bearer …` on every
                // request. The token is read here, from the one place the config
                // names, and goes no further than the transport config.
                let mut transport_config =
                    StreamableHttpClientTransportConfig::with_uri(url.clone());
                if let Some(token) = config.bearer_token()? {
                    transport_config = transport_config.auth_header(token);
                }
                let transport = StreamableHttpClientTransport::from_config(transport_config);
                ().serve(transport)
                    .await
                    .map_err(|error| eyre!("{url} did not speak MCP: {error}"))?
            }
        }
    };
    let tools = running
        .list_all_tools()
        .await
        .map_err(|error| eyre!("listing tools: {error}"))?;
    let peer = running.peer().clone();
    Ok(Server {
        name: config.name.clone(),
        _running: running,
        peer,
        tools,
    })
}

/// The connected servers, shared by everything that calls through them.
pub type SharedMcp = Arc<McpHost>;
