//! `tsk mcp auth`: authorize one of this host's MCP servers, locally.
//!
//! This is the one `tsk` command that does not talk to the bot at all. It
//! runs on the machine whose toolserver serves the MCP servers, reads that
//! host's toolserver configuration (`--config`, or the default
//! `toolserver.toml` when it is there), and runs the toolserver library's
//! oauth login for the named server — the browser flow that stores the
//! issued credentials where the server's `[mcp.oauth]` settings name. The
//! daemon then refreshes from that file; the person only has to reload or
//! restart it to pick the new credentials up.

use std::path::PathBuf;

use stable_eyre::eyre::{Result, eyre};
use tsukuyomi_toolserver::config::{Config, McpServerConfig, OAuthGrant};

/// Authorize the MCP server `name` in this host's toolserver configuration.
///
/// Resolves the configuration (`--config`, else the default path when it
/// exists, else an error naming that path), finds the server, logs in, and
/// says where the credentials were saved. No signal is sent: reloading the
/// toolserver is the operator's call, and the printed hint says so.
pub async fn auth(name: &str, config_file: Option<PathBuf>) -> Result<()> {
    let config = load_config(config_file)?;
    let server = find_server(&config, name)?;
    tsukuyomi_toolserver::oauth::login(server).await?;
    println!(
        "mcp server {name}: authorized; credentials saved. Reload or restart the toolserver to pick them up — `kill -HUP <pid>` if it is systemd-managed, else restart it."
    );
    Ok(())
}

/// The toolserver configuration this command reads: `--config` when given,
/// else the default path when a file is there. Anything else is an error
/// naming the default path, because this command runs on the toolserver's
/// host and must not guess at some other configuration.
fn load_config(config_file: Option<PathBuf>) -> Result<Config> {
    if let Some(path) = config_file {
        return Config::load(&path);
    }
    match Config::default_path() {
        Some(path) if path.exists() => Config::load(&path),
        Some(path) => Err(eyre!(
            "no toolserver configuration at {} and no --config given: \
             `tsk mcp auth` runs on the toolserver's host and reads that host's toolserver.toml; \
             pass --config FILE to name one",
            path.display()
        )),
        None => Err(eyre!(
            "no toolserver configuration path could be derived ($XDG_CONFIG_HOME and $HOME are both unset) \
             and no --config given; pass --config FILE to name this host's toolserver.toml"
        )),
    }
}

/// The MCP server `name` in `config`, when it is one `mcp auth` can
/// authorize: an HTTP server with oauth `authorization_code` settings.
/// Anything else is refused saying what it is instead — an unknown name
/// lists what is configured, a `client_credentials` server needs no login,
/// and a child-process server has no OAuth at all.
pub fn find_server<'a>(config: &'a Config, name: &str) -> Result<&'a McpServerConfig> {
    let Some(server) = config.mcp.iter().find(|server| server.name == name) else {
        let available: Vec<&str> = config
            .mcp
            .iter()
            .map(|server| server.name.as_str())
            .collect();
        return Err(eyre!(
            "no mcp server named {name} in the toolserver configuration; available: {}",
            if available.is_empty() {
                "(none)".to_string()
            } else {
                available.join(", ")
            }
        ));
    };
    match &server.oauth {
        Some(oauth) if oauth.grant == OAuthGrant::AuthorizationCode => Ok(server),
        Some(_) => Err(eyre!(
            "mcp server {name} is configured for the oauth client_credentials grant, which needs no login \
             (its client exchanges its secret directly); `tsk mcp auth` authorizes only authorization_code servers"
        )),
        None if server.command.is_some() => Err(eyre!(
            "mcp server {name} is a child-process (command) server; it has no OAuth to log in to — \
             `tsk mcp auth` authorizes only HTTP servers with oauth authorization_code settings"
        )),
        None => Err(eyre!(
            "mcp server {name} names no oauth settings; `tsk mcp auth` authorizes only HTTP servers with \
             [mcp.oauth] grant = \"authorization_code\" (a bearer_token_env/file server needs no login)"
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use tsukuyomi_toolserver::config::{McpOAuthConfig, OAuthGrant};

    use super::*;

    fn server(
        name: &str,
        command: Option<&str>,
        url: Option<&str>,
        oauth: Option<McpOAuthConfig>,
    ) -> McpServerConfig {
        McpServerConfig {
            name: name.to_string(),
            command: command.map(str::to_string),
            args: Vec::new(),
            env: BTreeMap::new(),
            url: url.map(str::to_string),
            bearer_token_env: None,
            bearer_token_file: None,
            oauth,
        }
    }

    fn oauth(grant: OAuthGrant) -> McpOAuthConfig {
        McpOAuthConfig {
            grant,
            client_id: None,
            client_secret_env: None,
            client_secret_file: None,
            credentials_file: Some(PathBuf::from("credentials.json")),
            redirect_uri: None,
            scopes: Vec::new(),
        }
    }

    fn config_with(mcp: Vec<McpServerConfig>) -> Config {
        Config {
            host_name: None,
            socket: None,
            mcp,
            websocket: None,
        }
    }

    #[test]
    fn find_server_finds_an_authorization_code_server() {
        let config = config_with(vec![server(
            "remote",
            None,
            Some("https://mcp.example.com/mcp"),
            Some(oauth(OAuthGrant::AuthorizationCode)),
        )]);
        let found = find_server(&config, "remote").expect("the authorization_code server");
        assert_eq!(found.name, "remote");
    }

    #[test]
    fn find_server_unknown_name_lists_what_is_configured() {
        let config = config_with(vec![
            server("alpha", Some("some-program"), None, None),
            server("beta", None, Some("https://mcp.example.com/mcp"), None),
        ]);
        let error = find_server(&config, "gamma").unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains("no mcp server named gamma") && message.contains("alpha, beta"),
            "an unknown name lists the configured servers: {message}"
        );
    }

    #[test]
    fn find_server_refuses_servers_mcp_auth_cannot_authorize() {
        // client_credentials needs no login.
        let config = config_with(vec![server(
            "service",
            None,
            Some("https://mcp.example.com/mcp"),
            Some(oauth(OAuthGrant::ClientCredentials)),
        )]);
        let error = format!("{:#}", find_server(&config, "service").unwrap_err());
        assert!(
            error.contains("client_credentials") && error.contains("needs no login"),
            "client_credentials is refused as needing no login: {error}"
        );

        // A child-process server has no OAuth.
        let config = config_with(vec![server("local", Some("some-program"), None, None)]);
        let error = format!("{:#}", find_server(&config, "local").unwrap_err());
        assert!(
            error.contains("child-process"),
            "a child-process server is refused as such: {error}"
        );

        // A plain HTTP server (bearer or open) names no oauth settings.
        let config = config_with(vec![server(
            "plain",
            None,
            Some("https://mcp.example.com/mcp"),
            None,
        )]);
        let error = format!("{:#}", find_server(&config, "plain").unwrap_err());
        assert!(
            error.contains("names no oauth settings"),
            "a server without oauth settings is refused as such: {error}"
        );
    }
}
