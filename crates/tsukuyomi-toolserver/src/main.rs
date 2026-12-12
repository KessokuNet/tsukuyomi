//! The `tsukuyomi-toolserver` program.
//!
//! ```text
//! tsukuyomi-toolserver                      serve the built-in tools on $XDG_RUNTIME_DIR/tsukuyomi-tools.sock
//! tsukuyomi-toolserver --socket PATH        serve them on another socket
//! tsukuyomi-toolserver --stdio              serve one client on stdin and stdout (for ssh)
//! tsukuyomi-toolserver --config FILE        read the host's name and MCP servers from FILE
//! ```
//!
//! Nothing on stdout but the wire in `--stdio` mode: everything a person might want to read
//! goes to stderr.

use std::path::PathBuf;

use clap::Parser;
use std::sync::Arc;

use tsukuyomi_toolserver::mcp::McpHost;
use tsukuyomi_toolserver::{Config, Registry, Server};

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
}

#[tokio::main]
async fn main() -> stable_eyre::Result<()> {
    stable_eyre::install()?;
    log();
    let arguments = Arguments::parse();

    let config = match &arguments.config {
        Some(path) => Config::load(path)?,
        None => match Config::default_path() {
            Some(path) if path.exists() => Config::load(&path)?,
            _ => Config::default(),
        },
    };

    let host_name = arguments
        .host
        .or_else(|| config.host_name.clone())
        .unwrap_or_else(machine_name);

    let mut registry = Registry::builtin();
    if !config.mcp.is_empty() {
        let mcp = McpHost::connect(&config.mcp).await;
        registry = registry.with_mcp(Arc::new(mcp));
    }
    // The values this host's config file hands its MCP servers under secret-shaped
    // names are known secrets here: masked in tool output, never logged. Only the
    // names decide; see `mask::values_from_env_pairs`. An HTTP server's bearer token
    // is one too, from whichever place (variable or file) its config names it: read
    // again here only to be gathered for masking, never logged.
    let mut configured_secrets = tsukuyomi_toolserver::mask::values_from_env_pairs(
        config
            .mcp
            .iter()
            .flat_map(|server| server.env.iter())
            .map(|(name, value)| (name.clone(), value.clone())),
    );
    configured_secrets.extend(
        config
            .mcp
            .iter()
            .filter_map(|server| server.bearer_token().ok().flatten()),
    );
    let server = Server::new(host_name.clone())
        .with_registry(registry)
        .with_secret_values(configured_secrets);

    if arguments.stdio {
        tracing::info!("tsukuyomi tool server {host_name}: serving one client on stdin and stdout");
        return server.serve_stdio().await.map_err(Into::into);
    }

    let socket = arguments
        .socket
        .or_else(|| config.socket.clone())
        .unwrap_or_else(default_socket);
    tracing::info!(
        "tsukuyomi tool server {host_name}: listening on {}",
        socket.display()
    );
    server.serve_unix(&socket).await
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
