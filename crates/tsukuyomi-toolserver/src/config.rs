//! The server's own file: what it calls itself, where its socket lives, and which MCP
//! servers it runs.
//!
//! Everything here is the *host's* business, not the client's: the client learns the host's
//! name and its tools from the greeting, and never reads this file.
//!
//! ```toml
//! # ~/.config/tsukuyomi/toolserver.toml
//! host_name = "kikuri"
//! socket = "/run/user/1000/tsukuyomi-tools.sock"
//!
//! # A stdio child, its tools advertised as surrealdb.query and so on.
//! [[mcp]]
//! name = "surrealdb"
//! command = "surreal-mcp-server"
//! args = ["--url", "http://surrealdb:8000"]
//! env = { SURREAL_USER = "root" }
//!
//! # An HTTP endpoint, its tools advertised as exa.web_search_exa and so on. A token
//! the endpoint asks for is named where it lives, never written here: the variable
//! (`bearer_token_env`) or the file (`bearer_token_file`) holding it.
//! [[mcp]]
//! name = "exa"
//! url = "https://mcp.exa.ai/mcp"
//! bearer_token_env = "EXA_API_KEY"
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// Settings for one tool server.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// What this host calls itself in the greeting; the machine's name by default.
    pub host_name: Option<String>,
    /// The socket to serve when `--socket` names none.
    pub socket: Option<PathBuf>,
    /// MCP servers this host runs itself. Their tools join the catalog as
    /// `<server>.<tool>`, and the agent prefixes the host name when it merges catalogs.
    #[serde(default)]
    pub mcp: Vec<McpServerConfig>,
}

/// One MCP server this host serves tools from.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpServerConfig {
    /// The prefix its tools are advertised under.
    pub name: String,
    /// The program to run, for a stdio server.
    pub command: Option<String>,
    /// Its arguments.
    #[serde(default)]
    pub args: Vec<String>,
    /// Environment for the program, over its inherited environment.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The endpoint, for a streamable-HTTP server.
    pub url: Option<String>,
    /// The variable holding the bearer token an HTTP server is called with, for a
    /// `url` server. The config names where the token is, never what it is; at most
    /// one of this and `bearer_token_file` may be given.
    pub bearer_token_env: Option<String>,
    /// The file holding the bearer token an HTTP server is called with, for a `url`
    /// server: the path, never the secret. At most one of this and
    /// `bearer_token_env` may be given.
    pub bearer_token_file: Option<PathBuf>,
}

impl Config {
    /// Read a settings file.
    pub fn load(path: impl AsRef<Path>) -> stable_eyre::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&text)?)
    }

    /// The secret-shaped values this config hands its MCP servers: the values of every
    /// server's secret-named `env` pairs, and each server's bearer token where one is
    /// readable. These are known secrets here, gathered for masking and never logged;
    /// only the names decide which `env` values qualify. Startup and reload share this
    /// one gathering, so a value stops being masked exactly when its server leaves the
    /// config.
    pub fn configured_secrets(&self) -> Vec<String> {
        let mut secrets = crate::mask::values_from_env_pairs(
            self.mcp
                .iter()
                .flat_map(|server| server.env.iter())
                .map(|(name, value)| (name.clone(), value.clone())),
        );
        secrets.extend(
            self.mcp
                .iter()
                .filter_map(|server| server.bearer_token().ok().flatten()),
        );
        secrets
    }

    /// The file a run picks up without being told: `$XDG_CONFIG_HOME/tsukuyomi/toolserver.toml`.
    pub fn default_path() -> Option<PathBuf> {
        if let Some(config) = std::env::var_os("XDG_CONFIG_HOME") {
            return Some(PathBuf::from(config).join("tsukuyomi/toolserver.toml"));
        }
        std::env::var_os("HOME")
            .map(|home| PathBuf::from(home).join(".config/tsukuyomi/toolserver.toml"))
    }
}

impl McpServerConfig {
    /// Whether this server is a child process (`command`) or an endpoint (`url`).
    ///
    /// A bearer token belongs to an endpoint: naming one for a child process is
    /// refused rather than quietly ignored, as is naming both places a token is
    /// read from — a token comes from one place, so give one.
    pub fn transport(&self) -> stable_eyre::Result<Transport> {
        match (&self.command, &self.url) {
            (Some(command), None) => {
                if self.bearer_token_env.is_some() || self.bearer_token_file.is_some() {
                    stable_eyre::eyre::bail!(
                        "mcp server {} starts a child process and names a bearer token; \
                         tokens are for a url server, so give the token to one",
                        self.name
                    );
                }
                Ok(Transport::ChildProcess {
                    command: command.clone(),
                })
            }
            (None, Some(url)) => {
                if let (Some(variable), Some(path)) =
                    (&self.bearer_token_env, &self.bearer_token_file)
                {
                    stable_eyre::eyre::bail!(
                        "mcp server {} names both the bearer token variable {variable} and the file {}; \
                         a token comes from one place, so give one",
                        self.name,
                        path.display()
                    );
                }
                Ok(Transport::Http { url: url.clone() })
            }
            (Some(_), Some(_)) => stable_eyre::eyre::bail!(
                "mcp server {} names both command and url; give one",
                self.name
            ),
            (None, None) => stable_eyre::eyre::bail!("mcp server {} names neither command nor url", self.name),
        }
    }

    /// The bearer token this server is called with, read once from the one place
    /// the config names, or `None` when it names none (an endpoint that asks for
    /// no token).
    ///
    /// The value is a secret. It is returned to the caller that builds the HTTP
    /// client, and it is deliberately not a field of this config, so nothing
    /// that prints the config can print it.
    pub fn bearer_token(&self) -> stable_eyre::Result<Option<String>> {
        let owner = format!("mcp server {}", self.name);
        match (&self.bearer_token_env, &self.bearer_token_file) {
            (Some(variable), Some(path)) => stable_eyre::eyre::bail!(
                "{owner} names both the bearer token variable {variable} and the file {}; \
                 a token comes from one place, so give one",
                path.display()
            ),
            (Some(variable), None) => {
                let value = std::env::var(variable).unwrap_or_default();
                let value = value.trim();
                if value.is_empty() {
                    stable_eyre::eyre::bail!(
                        "{owner} reads its bearer token from the variable {variable}, and it is not set"
                    );
                }
                Ok(Some(value.to_string()))
            }
            (None, Some(path)) => {
                let text = std::fs::read_to_string(path).map_err(|error| {
                    stable_eyre::eyre::eyre!(
                        "{owner} reads its bearer token from {}: {error}",
                        path.display()
                    )
                })?;
                let value = text.trim();
                if value.is_empty() {
                    stable_eyre::eyre::bail!(
                        "{owner} reads its bearer token from {}, and that file is empty",
                        path.display()
                    );
                }
                Ok(Some(value.to_string()))
            }
            (None, None) => Ok(None),
        }
    }
}

/// How an MCP server is reached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transport {
    /// A program speaking MCP on its own stdin and stdout.
    ChildProcess {
        /// The program.
        command: String,
    },
    /// A streamable-HTTP endpoint.
    Http {
        /// The URL.
        url: String,
    },
}
