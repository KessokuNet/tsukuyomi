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
//! # An HTTP endpoint, its tools advertised as exa.web_search_exa and so on.
//! [[mcp]]
//! name = "exa"
//! url = "https://mcp.exa.ai/mcp"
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
}

impl Config {
    /// Read a settings file.
    pub fn load(path: impl AsRef<Path>) -> stable_eyre::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&text)?)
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
    pub fn transport(&self) -> stable_eyre::Result<Transport> {
        match (&self.command, &self.url) {
            (Some(command), None) => Ok(Transport::ChildProcess {
                command: command.clone(),
            }),
            (None, Some(url)) => Ok(Transport::Http { url: url.clone() }),
            (Some(_), Some(_)) => stable_eyre::eyre::bail!(
                "mcp server {} names both command and url; give one",
                self.name
            ),
            (None, None) => stable_eyre::eyre::bail!("mcp server {} names neither command nor url", self.name),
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
