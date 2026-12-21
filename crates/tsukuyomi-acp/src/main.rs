//! The `tsukuyomi-acp` program: an ACP agent whose session is a bot session.
//!
//! ```text
//! tsukuyomi-acp                     speak ACP on stdin and stdout (what an editor spawns)
//! tsukuyomi-acp check               report what the bridge can reach, and stop
//! ```
//!
//! Nothing but the protocol's own frames goes to stdout, because that is the wire: the
//! line a person might read goes to stderr. `check` is the exception — it is not serving,
//! so its report is stdout.
//!
//! # Configuration
//!
//! Every setting has a flag and an environment variable, and none of them is a secret
//! written into the program:
//!
//! | flag | environment | default |
//! |---|---|---|
//! | `--pots` | `TSUKUYOMI_POTS_URL` | `http://127.0.0.1:8787` |
//! | `--token` | `TSUKUYOMI_POTS_TOKEN` | none (the channel is `auth: "none"` today) |
//! | `--prefix` | `TSUKUYOMI_ACP_PREFIX` | `tsukuyomi` |
//! | `--room` | `TSUKUYOMI_ACP_ROOM` | none (derived from the session's working directory) |
//! | `--turn-timeout` | `TSUKUYOMI_ACP_TURN_TIMEOUT` | `1800` seconds |
//! | `--tool-socket` | `TSUKUYOMI_TOOLS` (one path, or several separated by `:`) | `$XDG_RUNTIME_DIR/tsukuyomi-tools.sock` |
//!
//! # What an editor puts in its configuration
//!
//! Zed, in `settings.json`, once the binary is on the machine:
//!
//! ```json
//! {
//!   "agent_servers": {
//!     "tsukuyomi": {
//!       "command": "/home/kaguya/.cargo/bin/tsukuyomi-acp",
//!       "args": ["--pots", "http://100.123.127.111:8787"],
//!       "env": {}
//!     }
//!   }
//! }
//! ```
//!
//! The token, when the channel has one, belongs in `"env": {"TSUKUYOMI_POTS_TOKEN":
//! "…"}`, which is a file Zed reads rather than a command line any process on the machine
//! can see.

use std::path::PathBuf;
use std::time::Duration;

use stable_eyre::eyre::{Context, Result, eyre};
use clap::{Parser, Subcommand};
use tsukuyomi_acp::pots::{DEFAULT_BASE, Frame, Pots};
use tsukuyomi_acp::sessions::{DEFAULT_PREFIX, Session, WebSessions, session_for};
use tsukuyomi_acp::tools;
use tsukuyomi_acp::{Server, ServerConfig};

#[derive(Debug, Parser)]
#[command(
    name = "tsukuyomi-acp",
    version,
    about = "An ACP agent on stdin and stdout, whose session is a pots session: prompts go to the bot, and what the turn does streams back.",
    after_help = "The bot needs its web channel reachable (--pots), today at http://100.123.127.111:8787 on the tailnet.\n\
                  `tsukuyomi-acp check` says whether it is."
)]
struct Arguments {
    /// The bot's web channel: `http://host:port`, no trailing path.
    #[arg(long, env = "TSUKUYOMI_POTS_URL", default_value = DEFAULT_BASE)]
    pots: String,

    /// The web channel's token, when it has one. Never put it on a command line others can see.
    #[arg(long, env = "TSUKUYOMI_POTS_TOKEN")]
    token: Option<String>,

    /// The prefix of the room a session derives, so two bots do not share one.
    #[arg(long, env = "TSUKUYOMI_ACP_PREFIX", default_value = DEFAULT_PREFIX)]
    prefix: String,

    /// A room to pin every session to, instead of deriving one from the working directory.
    #[arg(long, env = "TSUKUYOMI_ACP_ROOM")]
    room: Option<String>,

    /// How long a prompt may wait for its turn, in seconds.
    #[arg(long, env = "TSUKUYOMI_ACP_TURN_TIMEOUT", default_value_t = 30 * 60)]
    turn_timeout: u64,

    /// The local tool servers' sockets, for the tool path `check` reports: give the flag
    /// once per host, or one `TSUKUYOMI_TOOLS` value with `:` between them.
    #[arg(
        long = "tool-socket",
        env = "TSUKUYOMI_TOOLS",
        value_delimiter = ':',
        default_values_os_t = [tools::default_socket()]
    )]
    tool_sockets: Vec<PathBuf>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Report what the bridge can reach: the bot, the session's room, the tool host. Nothing is served.
    Check,
}

#[tokio::main]
async fn main() -> Result<()> {
    stable_eyre::install()?;
    log();
    let arguments = Arguments::parse();
    let pots = Pots::new(arguments.pots.clone(), arguments.token.clone())?;
    match arguments.command {
        Some(Command::Check) => check(&arguments, &pots).await,
        None => serve(arguments, pots).await,
    }
}

/// Log to stderr, at `RUST_LOG`, or `info` when it says nothing.
///
/// The client and the protocol own stdout: anything a person might read goes here, so a
/// journal or a terminal can show it without the wire noticing.
fn log() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

/// The ACP agent, on stdin and stdout, until the client closes them.
async fn serve(arguments: Arguments, pots: Pots) -> Result<()> {
    let server = Server::new(
        std::sync::Arc::new(WebSessions::new(pots.clone())),
        ServerConfig {
            prefix: arguments.prefix.clone(),
            room: arguments.room.clone(),
            turn_timeout: Duration::from_secs(arguments.turn_timeout),
        },
    );
    tracing::info!(
        "tsukuyomi-acp {}: ACP on stdin/stdout, sessions at {} (room prefix `{}`)",
        env!("CARGO_PKG_VERSION"),
        pots.base(),
        arguments.prefix,
    );
    server
        .serve(agent_client_protocol::Stdio::new())
        .await
        .map_err(|error| eyre!("the ACP connection ended: {error}"))
}

/// Say what is reachable, and fail when the one thing that must be reached is not.
async fn check(arguments: &Arguments, pots: &Pots) -> Result<()> {
    let mut failures = 0;
    println!("tsukuyomi-acp {} (check)", env!("CARGO_PKG_VERSION"));
    println!("pots: {}", pots.base());
    println!(
        "token: {}",
        if pots.has_token() {
            "configured"
        } else {
            "none (the channel must be auth \"none\")"
        }
    );

    match pots.health().await {
        Ok(health) => println!(
            "health: ok, channel `{}`, {} places, work bus {}",
            health.channel,
            health.places,
            if health.watching { "live" } else { "absent" }
        ),
        Err(error) => {
            failures += 1;
            println!("health: FAILED: {error:#}");
        }
    }
    match pots.me().await {
        Ok(me) => println!(
            "me: bot `{}`, user `{}` ({}), auth `{}`",
            me.bot, me.user, me.person, me.auth
        ),
        Err(error) => {
            failures += 1;
            println!("me: FAILED: {error:#}");
        }
    }

    let cwd = std::env::current_dir().context("the current directory cannot be read")?;
    let session = match &arguments.room {
        Some(room) => Session::new(room),
        None => session_for(&arguments.prefix, &cwd),
    };
    match session {
        Ok(session) => {
            println!(
                "session here: {} (room `{}`, place `{}`)",
                session.id(),
                session.room(),
                session.place()
            );
            match pots.ensure_place(session.room()).await {
                Ok(place) => println!("place: {} ready", place.place),
                Err(error) => {
                    failures += 1;
                    println!("place: FAILED: {error:#}");
                }
            }
            // The stream is the half of the API a prompt depends on and the half a health
            // check cannot see: open it, read the hello, and close it again.
            match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                async {
                    let mut events = pots.stream(session.room(), None).await?;
                    events.next().await
                },
            )
            .await
            {
                Ok(Ok(Some(event))) => match event.frame {
                    Frame::Hello { working, newest, .. } => println!(
                        "stream: hello, the bot is {} (newest frame {newest})",
                        if working { "working here" } else { "idle" }
                    ),
                    other => println!("stream: opened, first frame {other:?}"),
                },
                Ok(Ok(None)) => {
                    failures += 1;
                    println!("stream: closed before its hello");
                }
                Ok(Err(error)) => {
                    failures += 1;
                    println!("stream: FAILED: {error:#}");
                }
                Err(_) => {
                    failures += 1;
                    println!("stream: no hello within 5 seconds");
                }
            }
        }
        Err(error) => {
            failures += 1;
            println!("session here: FAILED: {error:#}");
        }
    }

    for socket in &arguments.tool_sockets {
        println!("tool socket: {}", socket.display());
        match tools::inspect(socket, &cwd, Some("tsukuyomi-acp")).await {
            Ok(catalog) => {
                let names: Vec<&str> = catalog
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect();
                println!(
                    "tool host: {} ({} tools: {}; commands: {})",
                    catalog.host.as_deref().unwrap_or("unnamed"),
                    catalog.tools.len(),
                    names.join(", "),
                    catalog.commands.join(", ")
                );
            }
            Err(error) => {
                // The tool host is for the loop that is not here yet, so a missing socket is
                // a warning: the bridge itself works without one.
                println!("tool host: not reachable ({error:#})");
            }
        }
    }

    if failures > 0 {
        stable_eyre::eyre::bail!("{failures} check(s) failed");
    }
    Ok(())
}
