//! The `tsukuyomi-toolserver` program.
//!
//! ```text
//! tsukuyomi-toolserver                      serve the built-in tools on $XDG_RUNTIME_DIR/tsukuyomi-tools.sock
//! tsukuyomi-toolserver --socket PATH        serve them on another socket
//! tsukuyomi-toolserver --stdio              serve one client on stdin and stdout (for ssh)
//! tsukuyomi-toolserver --websocket ADDR     serve the wire over WebSocket on ADDR (mTLS from [websocket.tls])
//! tsukuyomi-toolserver --config FILE        read the host's name, MCP servers and WebSocket listener from FILE
//! tsukuyomi-toolserver mcp login NAME       authorize an oauth (authorization_code) MCP server in a browser
//! ```
//!
//! In socket mode, `SIGWINCH` and `SIGHUP` re-read that config file and swap the host
//! name, the MCP catalog and the configured masked values live, without dropping the
//! socket or its token. A `--stdio` process is one ssh-launched connection, so it
//! watches no signals: there, a hangup is a disconnect, not a reload.
//!
//! Nothing on stdout but the wire in `--stdio` mode: everything a person might want to read
//! goes to stderr.

use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
use stable_eyre::eyre::eyre;

use tsukuyomi_toolserver::{Config, Registry, Server, WebSocketConfig};

#[derive(Debug, Parser)]
#[command(
    name = "tsukuyomi-toolserver",
    version,
    about = "The host side of tsukuyomi's tool protocol: run tools on this machine, answer a client on a unix socket or over --stdio.",
    after_help = "The wire is tsukuyomi-toolhost's: NDJSON frames, hello/welcome, tool.list and tool.call.\n\
                  `ssh <host> tsukuyomi-toolserver --stdio` is the same server without a socket."
)]
struct Arguments {
    /// A TOML settings file: the host's name, its socket and the MCP servers it runs.
    #[arg(long, short)]
    config: Option<PathBuf>,

    /// What this host calls itself in the greeting (the machine's name by default).
    #[arg(long)]
    host: Option<String>,

    /// Serve on this unix socket instead of $XDG_RUNTIME_DIR/tsukuyomi-tools.sock.
    #[arg(long, conflicts_with = "stdio")]
    socket: Option<PathBuf>,

    /// Serve one client on stdin and stdout, for `ssh <host> tsukuyomi-toolserver --stdio`.
    #[arg(long)]
    stdio: bool,

    /// Also serve the wire over WebSocket on this address (the config's `[websocket]`
    /// listener when unset). It is mTLS, and the certificates come from `[websocket.tls]`.
    #[arg(long, conflicts_with = "stdio")]
    websocket: Option<std::net::SocketAddr>,

    /// An MCP administration command instead of serving (see `mcp login`).
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Administer the config's MCP servers.
    Mcp(McpArgs),
}

#[derive(Debug, clap::Args)]
struct McpArgs {
    #[command(subcommand)]
    action: McpAction,
}

#[derive(Debug, Subcommand)]
enum McpAction {
    /// Log in to one oauth MCP server: open its authorization URL in a
    /// browser and store the issued credentials where its config names.
    Login(LoginArgs),
}

#[derive(Debug, clap::Args)]
struct LoginArgs {
    /// The name of the MCP server in the config to authorize.
    name: String,

    /// A TOML settings file, instead of the top-level `--config` or the default path.
    #[arg(long, short)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> stable_eyre::Result<()> {
    stable_eyre::install()?;
    log();
    let arguments = Arguments::parse();

    if let Some(command) = &arguments.command {
        return mcp_command(&arguments, command).await;
    }

    let config = match &arguments.config {
        Some(path) => Config::load(path)?,
        None => match Config::default_path() {
            Some(path) if path.exists() => Config::load(&path)?,
            _ => Config::default(),
        },
    };

    let host_name = arguments
        .host
        .clone()
        .or_else(|| config.host_name.clone())
        .unwrap_or_else(machine_name);

    let registry = Registry::from_config(&config).await;
    let server = Server::new(host_name.clone())
        .with_registry(registry)
        .with_secret_values(config.configured_secrets());

    if arguments.stdio {
        tracing::info!("tsukuyomi tool server {host_name}: serving one client on stdin and stdout");
        return server.serve_stdio().await.map_err(Into::into);
    }

    let socket = arguments
        .socket
        .clone()
        .or_else(|| config.socket.clone())
        .unwrap_or_else(default_socket);
    tracing::info!(
        "tsukuyomi tool server {host_name}: listening on {}",
        socket.display()
    );

    // The network listener is the flag's address when given, else the config's. TLS
    // settings are always the config's, since a certificate is a file, not a flag.
    let websocket = arguments
        .websocket
        .or_else(|| config.websocket.as_ref().map(|websocket| websocket.listen))
        .map(|listen| WebSocketConfig {
            listen,
            tls: config
                .websocket
                .as_ref()
                .and_then(|websocket| websocket.tls.clone()),
        });
    if let Some(websocket) = &websocket {
        websocket.check()?;
    }
    let acceptor = match websocket
        .as_ref()
        .and_then(|websocket| websocket.tls.as_ref())
    {
        Some(tls) => Some(tsukuyomi_toolserver::tls::acceptor(tls)?),
        None => None,
    };
    let listener = match &websocket {
        Some(websocket) => {
            tracing::info!(
                "tsukuyomi tool server {host_name}: websocket on {}",
                websocket.listen
            );
            Some(tokio::net::TcpListener::bind(websocket.listen).await?)
        }
        None => None,
    };

    // A reload signal re-reads the config and swaps the serving state live. (`--stdio`
    // returned above — there a hangup is a disconnect.) The listener, its TLS acceptor and
    // the socket never change on a reload; a changed one is logged restart-required.
    let reloading = server.clone();
    let config_flag = arguments.config.clone();
    let host_flag = arguments.host.clone();
    let socket_flag = arguments.socket.clone();
    let serving_socket = socket.clone();
    let websocket_flag = arguments.websocket;
    let serving_websocket = websocket.clone();
    tokio::spawn(async move {
        watch_reloads(
            reloading,
            config_flag,
            host_flag,
            socket_flag,
            serving_socket,
            websocket_flag,
            serving_websocket,
        )
        .await;
    });

    match listener {
        // Both transports at once: the local socket stays available to a client on this
        // machine while the network listener serves the others.
        Some(listener) => {
            let socket_server = server.clone();
            let serving_socket = socket.clone();
            tokio::spawn(async move {
                if let Err(error) = socket_server.serve_unix(&serving_socket).await {
                    tracing::error!(%error, "the tool server's unix socket stopped");
                }
            });
            server.serve_websocket(listener, acceptor).await
        }
        None => server.serve_unix(&socket).await,
    }
}

/// One `mcp` administration command instead of serving: resolve the config
/// exactly as startup would (the subcommand's `--config`, else the top-level
/// `--config`, else the default path when it exists), find the named server
/// in it, and run the command against it. `login` authorizes an
/// `authorization_code` oauth server; `oauth::begin_login` refuses any
/// server whose settings are not that.
async fn mcp_command(arguments: &Arguments, command: &Command) -> stable_eyre::Result<()> {
    let Command::Mcp(mcp) = command;
    let McpAction::Login(login) = &mcp.action;
    let config = match login.config.clone().or_else(|| arguments.config.clone()) {
        Some(path) => Config::load(path)?,
        None => match Config::default_path() {
            Some(path) if path.exists() => Config::load(&path)?,
            _ => Config::default(),
        },
    };
    let server = config
        .mcp
        .iter()
        .find(|server| server.name == login.name)
        .ok_or_else(|| {
            let available: Vec<&str> = config
                .mcp
                .iter()
                .map(|server| server.name.as_str())
                .collect();
            eyre!(
                "no mcp server named {} in the configuration; available: {}",
                login.name,
                if available.is_empty() {
                    "(none)".to_string()
                } else {
                    available.join(", ")
                }
            )
        })?;
    tsukuyomi_toolserver::oauth::login(server).await
}

/// Watch for reload signals and re-read the configuration on each, until the process
/// ends. One loop, awaiting each reload before the next signal is taken, so reloads
/// never overlap: two signals in flight become two sequential re-reads of the file as
/// it then stands.
///
/// `SIGWINCH` is what a container reload sends (`podman kill --signal=WINCH` from a
/// Quadlet `ExecReload`, reaching this process directly as PID 1), `SIGHUP` is the
/// bare-metal/systemd equivalent — the bot's convention. Tokio spells SIGWINCH
/// `window_change`.
async fn watch_reloads(
    server: Server,
    config_flag: Option<PathBuf>,
    host_flag: Option<String>,
    socket_flag: Option<PathBuf>,
    serving_socket: PathBuf,
    websocket_flag: Option<std::net::SocketAddr>,
    serving_websocket: Option<WebSocketConfig>,
) {
    let mut winch =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change()).ok();
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
    if winch.is_none() && hup.is_none() {
        tracing::warn!(
            "could not watch for reload signals; the configuration cannot be re-read live"
        );
        return;
    }
    loop {
        tokio::select! {
            _ = wait_signal(&mut winch) => {
                tracing::info!("WINCH: reloading the configuration");
                reload_config(
                    &server,
                    &config_flag,
                    &host_flag,
                    &socket_flag,
                    &serving_socket,
                    websocket_flag,
                    serving_websocket.as_ref(),
                )
                .await;
            }
            _ = wait_signal(&mut hup) => {
                tracing::info!("HUP: reloading the configuration");
                reload_config(
                    &server,
                    &config_flag,
                    &host_flag,
                    &socket_flag,
                    &serving_socket,
                    websocket_flag,
                    serving_websocket.as_ref(),
                )
                .await;
            }
        }
    }
}

/// Wait for one delivery of `signal`; pending forever when the handler could not be
/// installed, so that signal's arm simply never fires.
async fn wait_signal(signal: &mut Option<tokio::signal::unix::Signal>) {
    match signal {
        Some(signal) => {
            signal.recv().await;
        }
        None => std::future::pending::<()>().await,
    }
}

/// The configuration a reload would apply, resolved as startup resolved it, and the
/// file it came from (named for the log line).
///
/// A `--config` flag names a file this run was told to use, so its going missing is an
/// error like any other: the reload is refused whole. Without the flag, the default
/// file is loaded when it is there — one appearing after startup is picked up — and
/// its absence is simply the default configuration.
fn fresh_config(config_flag: &Option<PathBuf>) -> stable_eyre::Result<(Config, PathBuf)> {
    if let Some(path) = config_flag {
        return Ok((Config::load(path)?, path.clone()));
    }
    match Config::default_path() {
        Some(path) if path.exists() => Ok((Config::load(&path)?, path)),
        Some(path) => Ok((Config::default(), path)),
        None => Ok((Config::default(), PathBuf::from("(no default config path)"))),
    }
}

/// One reload: re-read the config file and swap what it describes into the running
/// server.
///
/// Any failure to load refuses the reload whole — the running registry, masker and
/// host name stand untouched, never half-applied. The socket and its token never
/// change on a reload: a config naming a different socket is logged restart-required
/// and the listener keeps serving the old one. The host name is the `--host` flag's
/// when given, else the fresh config's, else this machine's name.
async fn reload_config(
    server: &Server,
    config_flag: &Option<PathBuf>,
    host_flag: &Option<String>,
    socket_flag: &Option<PathBuf>,
    serving_socket: &Path,
    websocket_flag: Option<std::net::SocketAddr>,
    serving_websocket: Option<&WebSocketConfig>,
) {
    let (fresh, source) = match fresh_config(config_flag) {
        Ok(fresh) => fresh,
        Err(error) => {
            tracing::warn!(
                why = format!("{error:#}"),
                "configuration reload refused; keeping the running configuration"
            );
            return;
        }
    };
    let host_name = host_flag
        .clone()
        .or_else(|| fresh.host_name.clone())
        .unwrap_or_else(machine_name);
    let configured_socket = socket_flag
        .clone()
        .or_else(|| fresh.socket.clone())
        .unwrap_or_else(default_socket);
    if configured_socket != serving_socket {
        tracing::warn!(
            serving = %serving_socket.display(),
            configured = %configured_socket.display(),
            "the configuration changed the socket; restart-required: still serving the old socket"
        );
    }
    let configured_websocket = websocket_flag
        .or_else(|| fresh.websocket.as_ref().map(|websocket| websocket.listen))
        .map(|listen| WebSocketConfig {
            listen,
            tls: fresh
                .websocket
                .as_ref()
                .and_then(|websocket| websocket.tls.clone()),
        });
    if configured_websocket.as_ref() != serving_websocket {
        tracing::warn!(
            serving = ?serving_websocket.map(|websocket| websocket.listen),
            configured = ?configured_websocket.as_ref().map(|websocket| websocket.listen),
            "the configuration changed the websocket listener or its tls; restart-required: \
             still serving the old one"
        );
    }
    let tools = server.reload_from_config(&fresh, Some(host_name)).await;
    tracing::info!(
        config = %source.display(),
        mcp_servers = fresh.mcp.len(),
        tools,
        "configuration reloaded"
    );
}

/// Log to stderr, at `RUST_LOG`, or `info` when it says nothing.
///
/// `--stdio` puts the wire on stdout, so nothing else may go there: this is where a line a
/// person might read lands.
fn log() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

/// The socket a run serves without being told: the user's own runtime directory,
/// and `/var/tmp` when there is none (a small `/tmp` is not where a socket belongs).
fn default_socket() -> PathBuf {
    match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(runtime) => PathBuf::from(runtime).join("tsukuyomi-tools.sock"),
        None => std::env::temp_dir().join(format!("tsukuyomi-tools-{}.sock", std::process::id())),
    }
}

/// This machine's name, for the greeting.
fn machine_name() -> String {
    if let Ok(name) = std::env::var("HOSTNAME")
        && !name.is_empty()
    {
        return name;
    }
    std::fs::read_to_string("/etc/hostname")
        .map(|name| name.trim().to_string())
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "localhost".to_string())
}
