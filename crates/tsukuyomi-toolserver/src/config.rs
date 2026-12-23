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
//! # The same wire over the network, authenticated both ways with TLS (mTLS): this host
//! # presents the certificate and key below, and only a client whose certificate the CA
//! # signed is let in. The TCP listener is always mTLS: it runs the caller's commands.
//! [websocket]
//! listen = "0.0.0.0:7430"
//!
//! [websocket.tls]
//! cert_file = "/etc/tsukuyomi/toolserver.crt"
//! key_file = "/etc/tsukuyomi/toolserver.key"
//! client_ca_file = "/etc/tsukuyomi/clients-ca.crt"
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
//!
//! # An HTTP endpoint behind OAuth, authorization-code grant. One
//! `tsk mcp auth <name>` on this host authorizes it in a browser (the toolserver
//! binary's `mcp login <name>` alias does the same; a loopback
//! redirect the login listens on, or a callback URL pasted back); the tokens it
//! issues are kept in `credentials_file` (mode 0600), and the daemon refreshes
//! them from there. A pre-registered `client_id`/`client_secret_*` may be named;
//! without one the login registers a client dynamically.
//! [[mcp]]
//! name = "remote"
//! url = "https://mcp.example.com/mcp"
//!
//! [mcp.oauth]
//! grant = "authorization_code"
//! credentials_file = "remote.credentials.json"
//! # redirect_uri = "http://127.0.0.1:8765/callback"  # optional; a free loopback port is used when unset
//!
//! # An HTTP endpoint behind OAuth, client-credentials grant: a
//! pre-registered client exchanges its secret (`client_secret_env` or
//! `client_secret_file`, never written here) for a token with no browser, and
//! re-exchanges it when the server rejects the old one.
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
    /// The WebSocket listener, when this host is reached over the network.
    #[serde(default)]
    pub websocket: Option<WebSocketConfig>,
}

/// `[websocket]`: the same wire over TCP, optionally behind mTLS.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebSocketConfig {
    /// The address to bind, such as `0.0.0.0:7430`.
    pub listen: std::net::SocketAddr,
    /// TLS settings, required: the tool wire runs commands on this machine, so a TCP
    /// listener authenticates both ways before a frame is read.
    #[serde(default)]
    pub tls: Option<WebSocketTls>,
}

/// `[websocket.tls]`: the host's certificate, and the CA that signs clients.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebSocketTls {
    /// The certificate chain this host presents (PEM).
    pub cert_file: PathBuf,
    /// Its private key (PEM).
    pub key_file: PathBuf,
    /// The CA certificate(s) a client certificate must chain to (PEM): a client
    /// without one, or with one signed by another CA, is refused at the handshake.
    pub client_ca_file: PathBuf,
}

impl WebSocketConfig {
    /// Refuse a listener without mTLS: the wire runs the caller's commands.
    pub fn check(&self) -> stable_eyre::Result<()> {
        if self.tls.is_none() {
            stable_eyre::eyre::bail!(
                "[websocket] listens on {} and names no [websocket.tls]: the tool wire runs \
                 commands on this machine, so a TCP listener authenticates both ways with mTLS",
                self.listen
            );
        }
        Ok(())
    }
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
    /// OAuth settings for an HTTP (`url`) server, the `[mcp.oauth]` table. Absent
    /// means the endpoint is called with no credentials, or with the bearer token
    /// above — never both: naming a bearer token and oauth settings together is
    /// refused by [`Self::transport`].
    #[serde(default)]
    pub oauth: Option<McpOAuthConfig>,
}

/// OAuth settings for one HTTP MCP server: the `[mcp.oauth]` table under its
/// `[[mcp]]` entry. Client secrets are named where they live (`client_secret_env`
/// or `client_secret_file`), never written here, exactly like bearer tokens.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpOAuthConfig {
    /// Which flow obtains tokens: `authorization_code` (a browser login, renewed
    /// with the refresh token it issues) or `client_credentials` (a
    /// pre-registered client exchanging its secret, re-exchanged on expiry).
    pub grant: OAuthGrant,
    /// A pre-registered client id issued out of band by the authorization
    /// server. Not a secret; without one, `authorization_code` login registers
    /// a client dynamically, and `client_credentials` cannot run at all.
    pub client_id: Option<String>,
    /// The variable holding the oauth client secret. At most one of this and
    /// `client_secret_file` may be given, and only together with `client_id`.
    pub client_secret_env: Option<String>,
    /// The file holding the oauth client secret: the path, never the secret.
    /// At most one of this and `client_secret_env` may be given.
    pub client_secret_file: Option<PathBuf>,
    /// Where issued tokens are persisted as JSON, mode 0600: the credential
    /// store `authorization_code` refreshes from (required for that grant).
    /// For `client_credentials` it is optional — without it the exchanged
    /// token lives only in memory; with it, the current token is kept there.
    pub credentials_file: Option<PathBuf>,
    /// The redirect URI the authorization server sends the browser back to,
    /// for `authorization_code` login only. Unset, login listens on a free
    /// loopback port; a loopback URI with an explicit port is listened on
    /// exactly; any other URI is paste-only (the callback URL is pasted in).
    pub redirect_uri: Option<String>,
    /// The scopes to ask for. Empty lets the SDK select from the server's
    /// discovered metadata.
    #[serde(default)]
    pub scopes: Vec<String>,
}

/// Which OAuth flow an HTTP MCP server authenticates with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OAuthGrant {
    /// A browser login once (`tsk mcp auth`), then refresh-token renewal from
    /// `credentials_file`.
    AuthorizationCode,
    /// A pre-registered client_id/secret exchanged directly, re-exchanged
    /// whenever the server rejects the current token.
    ClientCredentials,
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
        // OAuth material is masked the same way: the client secret where one
        // is readable, and the access/refresh tokens a credentials file
        // currently holds — parsed leniently, values only (never logged),
        // because a tool result quoting one must not leak it.
        for server in &self.mcp {
            if let Ok(Some(secret)) = server.oauth_client_secret() {
                secrets.push(secret);
            }
            if let Some(oauth) = &server.oauth
                && let Some(path) = &oauth.credentials_file
                && let Ok(text) = std::fs::read_to_string(path)
                && let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
            {
                for field in ["access_token", "refresh_token"] {
                    if let Some(token) = value
                        .pointer(&format!("/token_response/{field}"))
                        .and_then(serde_json::Value::as_str)
                        .filter(|token| !token.is_empty())
                    {
                        secrets.push(token.to_string());
                    }
                }
            }
        }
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
        self.validate_oauth()?;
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

    /// Whether this server's oauth settings are coherent, refused with the
    /// server named. [`Self::transport`] calls this, so a configuration that
    /// would connect the wrong way is refused before either transport is
    /// built; `oauth::begin_login` calls it directly too.
    ///
    /// OAuth belongs to a `url` server, like a bearer token: naming it for a
    /// child process, or naming both a bearer token and oauth settings, is
    /// refused rather than quietly ignored — there is one way to authorize a
    /// server, so give one.
    pub fn validate_oauth(&self) -> stable_eyre::Result<()> {
        let Some(oauth) = &self.oauth else {
            return Ok(());
        };
        let owner = format!("mcp server {}", self.name);
        if self.command.is_some() {
            stable_eyre::eyre::bail!(
                "{owner} starts a child process and names oauth settings; \
                 oauth is for a url server, so give the oauth settings to one"
            );
        }
        if self.bearer_token_env.is_some() || self.bearer_token_file.is_some() {
            stable_eyre::eyre::bail!(
                "{owner} names both a bearer token and oauth settings; \
                 give one way to authorize the server"
            );
        }
        if let (Some(variable), Some(path)) = (&oauth.client_secret_env, &oauth.client_secret_file)
        {
            stable_eyre::eyre::bail!(
                "{owner} names both the oauth client secret variable {variable} and the file {}; \
                 a secret comes from one place, so give one",
                path.display()
            );
        }
        if (oauth.client_secret_env.is_some() || oauth.client_secret_file.is_some())
            && oauth.client_id.is_none()
        {
            stable_eyre::eyre::bail!(
                "{owner} names an oauth client secret without a client_id; \
                 give the client_id the secret belongs to"
            );
        }
        match oauth.grant {
            OAuthGrant::AuthorizationCode => {
                if oauth.credentials_file.is_none() {
                    stable_eyre::eyre::bail!(
                        "{owner} uses the oauth authorization_code grant without a credentials_file; \
                         name one (credentials_file) to store its tokens in"
                    );
                }
            }
            OAuthGrant::ClientCredentials => {
                if oauth.client_id.is_none() {
                    stable_eyre::eyre::bail!(
                        "{owner} uses the oauth client_credentials grant without a client_id; \
                         give the pre-registered client_id"
                    );
                }
                if oauth.client_secret_env.is_none() && oauth.client_secret_file.is_none() {
                    stable_eyre::eyre::bail!(
                        "{owner} uses the oauth client_credentials grant without a client secret; \
                         name one with client_secret_env or client_secret_file"
                    );
                }
            }
        }
        Ok(())
    }

    /// The oauth client secret this server authenticates with, read once from
    /// the one place its oauth settings name, or `None` when they name none
    /// (a public client, or no oauth settings at all).
    ///
    /// The value is a secret: it is returned only to the caller that builds
    /// the OAuth client, and gathered into the masker's known values — never
    /// logged, and never a field of this config.
    pub fn oauth_client_secret(&self) -> stable_eyre::Result<Option<String>> {
        let owner = format!("mcp server {}", self.name);
        let Some(oauth) = &self.oauth else {
            return Ok(None);
        };
        match (&oauth.client_secret_env, &oauth.client_secret_file) {
            (Some(variable), Some(path)) => stable_eyre::eyre::bail!(
                "{owner} names both the oauth client secret variable {variable} and the file {}; \
                 a secret comes from one place, so give one",
                path.display()
            ),
            (Some(variable), None) => {
                let value = std::env::var(variable).unwrap_or_default();
                let value = value.trim();
                if value.is_empty() {
                    stable_eyre::eyre::bail!(
                        "{owner} reads its oauth client secret from the variable {variable}, and it is not set"
                    );
                }
                Ok(Some(value.to_string()))
            }
            (None, Some(path)) => {
                let text = std::fs::read_to_string(path).map_err(|error| {
                    stable_eyre::eyre::eyre!(
                        "{owner} reads its oauth client secret from {}: {error}",
                        path.display()
                    )
                })?;
                let value = text.trim();
                if value.is_empty() {
                    stable_eyre::eyre::bail!(
                        "{owner} reads its oauth client secret from {}, and that file is empty",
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The rule: the TCP listener never speaks this wire without mTLS, because it runs the
    /// caller's commands — loopback included, where a browser page could otherwise reach it.
    #[test]
    fn a_websocket_listener_without_mtls_is_refused() {
        let parsed = |text: &str| -> WebSocketConfig {
            let config: Config = toml::from_str(text).expect("a config");
            config.websocket.expect("a websocket section")
        };
        for address in ["0.0.0.0:7430", "127.0.0.1:7430"] {
            let error = parsed(&format!("[websocket]\nlisten = \"{address}\"\n"))
                .check()
                .expect_err("a listener without mTLS");
            assert!(error.to_string().contains("mTLS"), "{error}");
        }
        assert!(
            parsed(
                "[websocket]\nlisten = \"0.0.0.0:7430\"\n\
                 [websocket.tls]\ncert_file = \"/c\"\nkey_file = \"/k\"\nclient_ca_file = \"/ca\"\n"
            )
            .check()
            .is_ok()
        );
    }
}
